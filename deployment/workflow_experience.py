"""Experience layer: decision records, their measured outcomes and the rules learned from them.

Layers (kept apart on purpose):
- theory: the prompt files written by the user (not touched here)
- records: AI buy/sell decisions and the user's MT4 arrows, each measured 24h later
- rules: lessons distilled weekly from records; AI rules are adopted/retired by counts,
  user rules (distilled from the user's arrows) are active from the start and never auto-retired
"""
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from threading import Lock

from fx_analyzer_mcp.bridge import load_config
from fx_analyzer_mcp.drawings import DrawingBridge
from fx_analyzer_mcp.review_export import LIMITS
from market_data import ReadOnlyEventStore
from workflow_memory import as_time, connection as memory_connection, valid_price

LOCK = Lock()
HORIZON = timedelta(hours=24)
GIVE_UP = timedelta(days=7)
ADOPT_SUPPORT = 3
RETIRE_MIN_USES = 5
RETIRE_WIN_RATE = 0.4
RETIRE_STREAK = 3
MAX_CONTEXT_RULES = 30
CANDIDATE_PREFIX = "__FX_AI_CANDIDATE_"
CANDIDATE_DESCRIPTION = "AI entry candidate"
SIDES = {"buy", "sell"}
PRICE = r"([0-9]+(?:\.[0-9]+)?)"
SL_PATTERN = re.compile(r"(?:\bSL\b|損切り?|ストップ)\s*[:：=]?\s*" + PRICE, re.IGNORECASE)
TP_PATTERN = re.compile(r"(?:\bTP\b|利確|利食い|ターゲット)\s*[:：=]?\s*" + PRICE, re.IGNORECASE)

SCHEMA = """
CREATE TABLE IF NOT EXISTS records(
  id TEXT PRIMARY KEY, kind TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
  entry_time TEXT NOT NULL, entry_price REAL NOT NULL, rationale TEXT NOT NULL,
  sl REAL, tp REAL, source_ref TEXT, used_rules TEXT NOT NULL DEFAULT '[]', created TEXT NOT NULL,
  outcome TEXT, metrics TEXT, evaluated_at TEXT);
CREATE TABLE IF NOT EXISTS rules(
  id TEXT PRIMARY KEY, source TEXT NOT NULL, statement TEXT NOT NULL, scope TEXT NOT NULL,
  status TEXT NOT NULL, support_ids TEXT NOT NULL DEFAULT '[]', wins INTEGER NOT NULL DEFAULT 0,
  losses INTEGER NOT NULL DEFAULT 0, uses INTEGER NOT NULL DEFAULT 0, retired_reason TEXT,
  created TEXT NOT NULL, updated TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS rule_uses(
  rule_id TEXT NOT NULL, record_id TEXT NOT NULL, slot TEXT NOT NULL, outcome TEXT,
  PRIMARY KEY(rule_id, record_id));
CREATE TABLE IF NOT EXISTS reviews(
  id INTEGER PRIMARY KEY AUTOINCREMENT, reviewed TEXT NOT NULL, engine TEXT, summary TEXT NOT NULL);
"""


def db_path():
    return load_config().database.parent / "forecast-memory.sqlite3"


def connection(path=None):
    db = memory_connection(path or db_path())
    db.executescript(SCHEMA)
    return db


def _now():
    return datetime.now(timezone.utc)


def _hash(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:24]


def _price(pattern, text):
    match = pattern.search(text)
    value = float(match[1]) if match else None
    return value if value is not None and valid_price(value) else None


# ---- records -------------------------------------------------------------------------------

def import_user_arrows(path=None):
    """Register the user's buy/sell arrows (with a written reason) from the synced Main-PC drawings."""
    config = load_config()
    bridge = DrawingBridge(config)
    found = inserted = skipped = 0
    now = _now().isoformat()
    with LOCK, closing(connection(path)) as db, db:
        for target in config.targets:
            record = bridge.get(target["source_id"], target["chart_id"], target["symbol"])
            for obj in (record or {}).get("objects", []):
                if obj.get("kind") != "arrow" or obj.get("direction") not in SIDES:
                    continue
                description = (obj.get("description") or "").strip()
                if (not description or obj.get("record_kind") == "candidate"
                        or obj["name"].startswith(CANDIDATE_PREFIX) or description == CANDIDATE_DESCRIPTION):
                    skipped += 1
                    continue
                anchor = (obj.get("anchors") or [{}])[0]
                entry_time = as_time(anchor.get("time"))
                if entry_time is None or not valid_price(anchor.get("price")):
                    skipped += 1
                    continue
                found += 1
                symbol = target["symbol"]
                record_id = "U" + _hash(symbol, obj["name"], anchor["time"], anchor["price"], description)
                cursor = db.execute(
                    """INSERT OR IGNORE INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,sl,tp,source_ref,created)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                    (record_id, "user_arrow", symbol, obj["direction"], entry_time.isoformat(), anchor["price"],
                     description[:4000], _price(SL_PATTERN, description), _price(TP_PATTERN, description),
                     f"{target['source_id']}/{target['chart_id']}/{obj['name']}@{record.get('revision', '')[:12]}", now))
                inserted += cursor.rowcount
    return {"found": found, "inserted": inserted, "skipped": skipped}


def _latest_close(chart):
    for frame in ("M5", "M15", "H1"):
        bars = chart.get("bars", {}).get(frame) or []
        if bars and valid_price(bars[0].get("close")):
            return bars[0]["close"]
    return None


def record_decision(slot, market_context, verdict, ready_symbols, path=None):
    """Store a buy/sell decision for later measurement and link the rules the judge cited."""
    cited = [rule for rule in verdict.get("usedRules", []) if isinstance(rule, str)][:20]
    with LOCK, closing(connection(path)) as db, db:
        known = {row["id"] for row in db.execute("SELECT id FROM rules")}
        cited = [rule for rule in dict.fromkeys(cited) if rule in known]
        decision, symbol = verdict.get("decision"), verdict.get("symbol", "")
        if decision not in SIDES or symbol not in ready_symbols:
            return {"recorded": False, "used_rules": cited}
        chart = next((c for c in market_context.get("charts", []) if c.get("symbol") == symbol), None)
        price = _latest_close(chart or {})
        entry_time = as_time(market_context.get("read_at"))
        if price is None or entry_time is None:
            return {"recorded": False, "used_rules": cited}
        record_id = "A" + _hash(slot, symbol, decision)
        db.execute(
            """INSERT OR IGNORE INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,source_ref,used_rules,created)
               VALUES(?,?,?,?,?,?,?,?,?,?)""",
            (record_id, "ai_decision", symbol, decision, entry_time.isoformat(), price,
             str(verdict.get("reason", ""))[:4000], "slot:" + slot, json.dumps(cited), _now().isoformat()))
        db.executemany("INSERT OR IGNORE INTO rule_uses(rule_id,record_id,slot) VALUES(?,?,?)",
                       [(rule, record_id, slot) for rule in cited])
        db.executemany("UPDATE rules SET uses = uses + 1, updated = ? WHERE id = ?",
                       [(_now().isoformat(), rule) for rule in cited])
    return {"recorded": True, "record_id": record_id, "used_rules": cited}


# ---- measurement ---------------------------------------------------------------------------

def _bars_after(store, target, entry, until):
    context = store.analysis_context(target["source_id"], target["chart_id"], target["symbol"], LIMITS)
    for frame, step in (("M5", timedelta(minutes=5)), ("H1", timedelta(hours=1))):
        rows = []
        for bar in context.get("bars", {}).get(frame, []):
            opened = as_time(bar.get("open_time"))
            if (opened is not None and bar.get("is_closed") is True and valid_price(bar.get("high"))
                    and valid_price(bar.get("low"))):
                rows.append((opened, bar["low"], bar["high"]))
        rows.sort()
        if rows and rows[0][0] <= entry + step:  # the series reaches back to the entry
            return frame, [row for row in rows if entry <= row[0] and row[0] + step <= until]
    return None, []


def measure(side, entry_price, sl, tp, bars):
    """Return (outcome, metrics) for one entry over closed bars (oldest first)."""
    sign = 1 if side == "buy" else -1
    mfe = mae = 0.0
    for opened, low, high in bars:
        favorable = (high - entry_price) if sign > 0 else (entry_price - low)
        adverse = (entry_price - low) if sign > 0 else (high - entry_price)
        hit_sl = sl is not None and ((low <= sl) if sign > 0 else (high >= sl))
        hit_tp = tp is not None and ((high >= tp) if sign > 0 else (low <= tp))
        mfe, mae = max(mfe, favorable), max(mae, adverse)
        if hit_sl or hit_tp:
            # Both inside one bar: the order is unknown, count it against the entry.
            outcome = "failed" if hit_sl else "worked"
            return outcome, {"mfe": mfe, "mae": mae, "first_hit": "sl" if hit_sl else "tp",
                             "hit_at": opened.isoformat(), "same_bar": hit_sl and hit_tp, "bars": len(bars)}
    if sl is not None or tp is not None:
        metrics = {"mfe": mfe, "mae": mae, "first_hit": None, "bars": len(bars)}
    else:
        metrics = {"mfe": mfe, "mae": mae, "bars": len(bars)}
    if mfe > 0 and mfe >= 2 * mae:
        return "worked", metrics
    if mae >= mfe:
        return "failed", metrics
    return "unclear", metrics


def evaluate_records(path=None):
    """Measure records whose 24h window has closed, then refresh rule statistics."""
    config = load_config()
    store = ReadOnlyEventStore(config.database)
    targets = {t["symbol"]: t for t in config.targets}
    now = _now()
    counts = {"worked": 0, "failed": 0, "unclear": 0, "waiting": 0}
    with LOCK, closing(connection(path)) as db, db:
        pending = db.execute("SELECT * FROM records WHERE outcome IS NULL").fetchall()
        for row in pending:
            entry = as_time(row["entry_time"])
            until = entry + HORIZON if entry else None
            if entry is None or until > now:
                counts["waiting"] += 1
                continue
            target = targets.get(row["symbol"])
            frame, bars = _bars_after(store, target, entry, until) if target else (None, [])
            if not bars:
                if now - entry < GIVE_UP:
                    counts["waiting"] += 1
                    continue
                outcome, metrics = "unclear", {"reason": "no_bars"}
            else:
                outcome, metrics = measure(row["side"], row["entry_price"], row["sl"], row["tp"], bars)
                metrics["frame"] = frame
            db.execute("UPDATE records SET outcome=?, metrics=?, evaluated_at=? WHERE id=?",
                       (outcome, json.dumps(metrics), now.isoformat(), row["id"]))
            db.execute("UPDATE rule_uses SET outcome=? WHERE record_id=?", (outcome, row["id"]))
            counts[outcome] += 1
        retired = _refresh_rule_stats(db, now)
    return {**counts, "retired": retired}


def _refresh_rule_stats(db, now):
    retired = []
    for rule in db.execute("SELECT * FROM rules").fetchall():
        uses = db.execute("""SELECT r.outcome FROM rule_uses u JOIN records r ON r.id = u.record_id
                             WHERE u.rule_id = ? AND r.outcome IN ('worked','failed')
                             ORDER BY r.entry_time""", (rule["id"],)).fetchall()
        outcomes = [u["outcome"] for u in uses]
        wins, losses = outcomes.count("worked"), outcomes.count("failed")
        db.execute("UPDATE rules SET wins=?, losses=? WHERE id=?", (wins, losses, rule["id"]))
        if rule["source"] != "ai" or rule["status"] == "retired":
            continue
        reason = None
        if len(outcomes) >= RETIRE_MIN_USES and wins / len(outcomes) < RETIRE_WIN_RATE:
            reason = f"使用{len(outcomes)}回で勝率{wins / len(outcomes):.0%}"
        elif len(outcomes) >= RETIRE_STREAK and all(o == "failed" for o in outcomes[-RETIRE_STREAK:]):
            reason = f"直近{RETIRE_STREAK}回連続で失敗"
        if reason:
            db.execute("UPDATE rules SET status='retired', retired_reason=?, updated=? WHERE id=?",
                       (reason, now.isoformat(), rule["id"]))
            retired.append(rule["id"])
    return retired


# ---- rules ---------------------------------------------------------------------------------

def _rule_view(row):
    return {"id": row["id"], "source": row["source"], "status": row["status"], "statement": row["statement"],
            "scope": json.loads(row["scope"]), "wins": row["wins"], "losses": row["losses"], "uses": row["uses"],
            "support": len(json.loads(row["support_ids"]))}


def rules_for_context(symbols, path=None):
    """Active rules relevant to the analysed symbols, user rules first."""
    try:
        with closing(connection(path)) as db:
            rows = db.execute("SELECT * FROM rules WHERE status='active'").fetchall()
    except (OSError, sqlite3.Error):
        return []
    rules = [_rule_view(row) for row in rows]
    rules = [r for r in rules if not r["scope"].get("symbol") or r["scope"]["symbol"] in symbols]
    rules.sort(key=lambda r: (r["source"] != "user", -(r["wins"] - r["losses"]), r["id"]))
    return [{k: r[k] for k in ("id", "source", "statement", "scope", "wins", "losses")} for r in rules[:MAX_CONTEXT_RULES]]


def review_input(path=None):
    """Material for the weekly review: measured records, graded forecast lines, current rules."""
    since = (_now() - timedelta(days=35)).isoformat()
    with closing(connection(path)) as db:
        last = db.execute("SELECT reviewed FROM reviews ORDER BY id DESC LIMIT 1").fetchone()
        records = [dict(r) for r in db.execute(
            """SELECT id,kind,symbol,side,entry_time,entry_price,rationale,sl,tp,used_rules,outcome,metrics
               FROM records WHERE outcome IS NOT NULL AND evaluated_at >= ? ORDER BY entry_time DESC LIMIT 80""", (since,))]
        forecasts = [dict(r) for r in db.execute(
            """SELECT id,symbol,side,issued,deadline,line,outcome,feedback FROM forecasts
               WHERE outcome IS NOT NULL AND reviewed >= ? ORDER BY reviewed DESC LIMIT 40""", (since,))]
        rules = [_rule_view(r) for r in db.execute("SELECT * FROM rules WHERE status != 'retired' ORDER BY id")]
    for record in records:
        record["used_rules"] = json.loads(record["used_rules"])
        record["metrics"] = json.loads(record["metrics"] or "{}")
    for forecast in forecasts:
        forecast["line"] = json.loads(forecast["line"])
    return {"since_last_review": last["reviewed"] if last else None, "records": records,
            "forecasts": forecasts, "rules": rules}


def apply_review(material, output, engine=None, path=None):
    """Apply the reviewer's proposals with the adoption rules enforced here, not by the model."""
    evidence = {r["id"]: r for r in material["records"]} | {f["id"]: f for f in material["forecasts"]}
    user_ids = {r["id"] for r in material["records"] if r["kind"] == "user_arrow"}
    now = _now().isoformat()
    added, activated, retired, ignored = [], [], [], []
    with LOCK, closing(connection(path)) as db, db:
        rules = {row["id"]: row for row in db.execute("SELECT * FROM rules")}
        for proposal in output.get("newRules", []):
            statement = str(proposal.get("statement", "")).strip()[:600]
            source = proposal.get("source")
            supports = [i for i in dict.fromkeys(proposal.get("supportIds", [])) if i in evidence]
            if not statement or source not in ("ai", "user") or not supports:
                ignored.append(statement[:40])
                continue
            if source == "user" and not set(supports) & user_ids:
                ignored.append(statement[:40])  # user rules must come from the user's own arrows
                continue
            scope = {k: str(v)[:80] for k, v in (proposal.get("scope") or {}).items()
                     if k in ("symbol", "frame", "side", "situation") and v}
            rule_id = ("UR" if source == "user" else "AR") + _hash(source, statement)[:8]
            if rule_id in rules:
                continue
            status = "active" if source == "user" or len(supports) >= ADOPT_SUPPORT else "candidate"
            db.execute("""INSERT INTO rules(id,source,statement,scope,status,support_ids,created,updated)
                          VALUES(?,?,?,?,?,?,?,?)""",
                       (rule_id, source, statement, json.dumps(scope, ensure_ascii=False), status,
                        json.dumps(supports), now, now))
            added.append(rule_id)
            if status == "active":
                activated.append(rule_id)
        for update in output.get("updates", []):
            row = rules.get(update.get("ruleId"))
            if row is None or row["status"] == "retired":
                continue
            supports = list(dict.fromkeys(json.loads(row["support_ids"]) +
                                          [i for i in update.get("supportIds", []) if i in evidence]))
            status = row["status"]
            if status == "candidate" and len(supports) >= ADOPT_SUPPORT:
                status = "active"
                activated.append(row["id"])
            db.execute("UPDATE rules SET support_ids=?, status=?, updated=? WHERE id=?",
                       (json.dumps(supports), status, now, row["id"]))
        for proposal in output.get("retire", []):
            row = rules.get(proposal.get("ruleId"))
            if row is None or row["source"] != "ai" or row["status"] == "retired":
                continue  # user rules are never retired automatically
            db.execute("UPDATE rules SET status='retired', retired_reason=?, updated=? WHERE id=?",
                       (("AIの振り返り: " + str(proposal.get("reason", "")))[:300], now, row["id"]))
            retired.append(row["id"])
        summary = {"added": added, "activated": activated, "retired": retired, "ignored": len(ignored),
                   "records": len(material["records"]), "forecasts": len(material["forecasts"])}
        db.execute("INSERT INTO reviews(reviewed, engine, summary) VALUES(?,?,?)",
                   (now, engine, json.dumps(summary, ensure_ascii=False)))
    return summary


def summary_markdown(path=None):
    """Human-readable list of rules and recent records for docker-shared/log/experience-rules.md."""
    with closing(connection(path)) as db:
        rules = [_rule_view(r) | {"reason": r["retired_reason"]} for r in db.execute("SELECT * FROM rules ORDER BY status, id")]
        counts = {r["outcome"] or "未評価": r["n"] for r in db.execute(
            "SELECT outcome, count(*) n FROM records GROUP BY outcome")}
        kinds = {r["kind"]: r["n"] for r in db.execute("SELECT kind, count(*) n FROM records GROUP BY kind")}
        last = db.execute("SELECT reviewed, engine, summary FROM reviews ORDER BY id DESC LIMIT 1").fetchone()
    label = {"active": "採用中", "candidate": "候補", "retired": "引退"}
    lines = ["# FX Analyzer 経験則", "",
             f"更新: {_now().astimezone(timezone(timedelta(hours=9))).strftime('%Y-%m-%d %H:%M JST')}", "",
             "## 記録", "",
             f"- AIの判断: {kinds.get('ai_decision', 0)}件 / ユーザーの矢印: {kinds.get('user_arrow', 0)}件",
             "- 結果: " + " / ".join(f"{k} {v}件" for k, v in sorted(counts.items())), ""]
    if last:
        lines += [f"直近の振り返り: {last['reviewed'][:16]}Z（{last['engine'] or '-'}） {last['summary']}", ""]
    for status in ("active", "candidate", "retired"):
        group = [r for r in rules if r["status"] == status]
        lines += [f"## {label[status]}（{len(group)}件）", ""]
        if not group:
            lines += ["なし", ""]
        for r in group:
            scope = " ".join(f"{k}={v}" for k, v in r["scope"].items())
            origin = "ユーザー" if r["source"] == "user" else "AI"
            lines.append(f"- **{r['id']}**（{origin}）{r['statement']}")
            lines.append(f"  - 範囲: {scope or '全般'} / 裏付け {r['support']}件 / 使用 {r['uses']}回・成功 {r['wins']}・失敗 {r['losses']}"
                         + (f" / 引退理由: {r['reason']}" if r.get("reason") else ""))
        lines.append("")
    return "\n".join(lines)
