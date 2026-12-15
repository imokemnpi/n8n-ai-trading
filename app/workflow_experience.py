"""Experience layer: decision records, their measured outcomes and the rules learned from them.

Layers (kept apart on purpose):
- theory: the prompt files written by the user (not touched here)
- records: AI buy/sell decisions and the user's MT4 arrows, each measured 24h later ("legacy" kinds);
  and finished trades mirrored from the virtual account ("trade" kinds): the AI trader's own trades
  (ai_trade) and the user's practice trades (practice), whose outcome is the real result in R
- rules: lessons distilled from records; AI rules are adopted/retired by counts,
  user rules (distilled from the user's arrows or practice rationales) are active from the start and never
  auto-retired. Legacy records are reviewed weekly; trade records are turned into rules by the AI trader
  itself when it is woken (workflow_ai_trade), with the same adoption rules enforced here.
- whatifs: orders that were not placed (workflow_whatif), replayed on the bars. They are never records: no R of theirs
  counts in an account or in a rule's wins/losses. Written before the outcome was known, a finished one is half a
  support for a rule; several on one and the same move, or on a move the trader also traded, count once.
- both sides count (2026-12-12, from Codex's review): a rule keeps its counterexamples (contra_ids, same weights) and is
  adopted only with ADOPT_RATIO times as much support. A rule that made a trader skip is judged on every plan it was
  named for (skip_detail): the order would have lost = the rule was right. No reviewer picks those.
- one loss is one piece of evidence (2026-12-12, from Codex's review): trades of the same symbol and side on the same
  move count once, and what already carries an adopted AI rule does not also carry a second one (net_support). An
  adopted rule left with too little of its own goes back to the candidates.
- owners: each AI trader keeps its own rules (rules.owner = "claude" | "codex"). A trader's evidence is its own
  trades (ai_trade for Claude, codex_trade for Codex) plus the user's practice trades, which both learn from.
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
WHATIF_SUPPORT = 0.5      # user decision 2026-12-12: a skipped plan written beforehand is half a real trade
WHATIF_ORIGINS = ("plan", "order")  # written beforehand; "late" and "missed" carry no weight
SAME_MOVE = timedelta(hours=4)
ADOPT_RATIO = 2           # support must be at least this many times the counterexamples
CONTRA_RETIRE = 3         # this much against it, and no less than the support: retired
SKIP_RETIRE_MOVES, SKIP_RETIRE_R = 6, 3.0  # a rule's skips: independent moves, and the R they would have made
RETIRE_MIN_USES = 5
RETIRE_WIN_RATE = 0.4
RETIRE_STREAK = 3
MAX_CONTEXT_RULES = 30
CANDIDATE_PREFIX = "__FX_AI_CANDIDATE_"
CANDIDATE_DESCRIPTION = "AI entry candidate"
SIDES = {"buy", "sell"}
LEGACY_KINDS = ("ai_decision", "user_arrow")
TRADE_KINDS = ("ai_trade", "codex_trade", "practice")
USER_KINDS = ("user_arrow", "practice")
OWNERS = ("claude", "codex")
OWN_KIND = {"claude": "ai_trade", "codex": "codex_trade"}  # plus "practice", shared by both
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
CREATE TABLE IF NOT EXISTS whatifs(
  id TEXT PRIMARY KEY, owner TEXT NOT NULL, origin TEXT NOT NULL, call_id TEXT, symbol TEXT NOT NULL, side TEXT NOT NULL,
  entry TEXT NOT NULL, price REAL NOT NULL, sl REAL NOT NULL, tp REAL NOT NULL, timeframe TEXT, reason TEXT, why_not TEXT,
  used_rules TEXT NOT NULL DEFAULT '[]', spread REAL NOT NULL DEFAULT 0, hours REAL NOT NULL, placed_at TEXT NOT NULL,
  status TEXT NOT NULL, filled_at TEXT, exit_at TEXT, exit_reason TEXT, r REAL, nearest REAL,
  repeats INTEGER NOT NULL DEFAULT 0, created TEXT NOT NULL, updated TEXT NOT NULL);
"""


def db_path():
    return load_config().database.parent / "forecast-memory.sqlite3"


SCENES = """
CREATE TABLE IF NOT EXISTS rule_scenes(
  id TEXT PRIMARY KEY, rule_id TEXT NOT NULL, owner TEXT NOT NULL, phase TEXT NOT NULL, call_id TEXT NOT NULL,
  symbol TEXT NOT NULL, placed_at TEXT NOT NULL, spread REAL NOT NULL DEFAULT 0, changed INTEGER NOT NULL,
  old TEXT NOT NULL, new TEXT NOT NULL, why TEXT, status TEXT NOT NULL, diff REAL, end_at TEXT, updated TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS rule_scenes_rule ON rule_scenes(rule_id, phase, placed_at);
"""  # old way against new way on the same scene: workflow_compare


def connection(path=None):
    db = memory_connection(path or db_path())
    db.executescript(SCHEMA + SCENES)
    if "owner" not in {row[1] for row in db.execute("PRAGMA table_info(rules)")}:
        # Rules made before the Codex trader belong to Claude (the only trader then).
        db.execute("ALTER TABLE rules ADD COLUMN owner TEXT NOT NULL DEFAULT 'claude'")
        db.commit()
    if "contra_ids" not in {row[1] for row in db.execute("PRAGMA table_info(rules)")}:
        try:
            db.execute("ALTER TABLE rules ADD COLUMN contra_ids TEXT NOT NULL DEFAULT '[]'")
            db.commit()
        except sqlite3.OperationalError:
            pass  # the other trader's thread added it at the same moment
    return db


def _owner(owner):
    if owner not in OWNERS:
        raise ValueError("unknown owner")
    return owner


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


# ---- trade records (virtual account) -------------------------------------------------------

def trade_outcome(r):
    if r is None:
        return "unclear"
    return "worked" if r > 0 else "failed" if r < 0 else "unclear"


def sync_trades(trades, path=None):
    """Mirror virtual-account trades into records and close them with their real result.

    Each trade: record_id, kind (ai_trade|practice), symbol, side, entry_time, entry_price, sl, tp, rationale,
    source_ref, used_rules, slot, status, r, exit_reason, exit_time, exit_price. A trade's cited rules are
    counted as used when the record is created (the order filled); their wins/losses follow the outcome.
    """
    now = _now().isoformat()
    added = closed = 0
    retired = []
    with LOCK, closing(connection(path)) as db, db:
        done = {row["id"] for row in db.execute(
            "SELECT id FROM records WHERE outcome IS NOT NULL AND kind IN (?,?,?)", TRADE_KINDS)}
        known_rules = {row["id"] for row in db.execute("SELECT id FROM rules")}
        for trade in trades:
            record_id = trade["record_id"]
            if record_id in done or trade["kind"] not in TRADE_KINDS:
                continue
            row = db.execute("SELECT outcome FROM records WHERE id=?", (record_id,)).fetchone()
            if row is None:
                cited = [r for r in dict.fromkeys(trade.get("used_rules") or []) if r in known_rules]
                db.execute(
                    """INSERT INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,sl,tp,source_ref,used_rules,created)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (record_id, trade["kind"], trade["symbol"], trade["side"], trade["entry_time"], trade["entry_price"],
                     str(trade.get("rationale") or "")[:4000], trade.get("sl"), trade.get("tp"), trade.get("source_ref"),
                     json.dumps(cited), now))
                db.executemany("INSERT OR IGNORE INTO rule_uses(rule_id,record_id,slot) VALUES(?,?,?)",
                               [(rule, record_id, trade.get("slot") or "") for rule in cited])
                db.executemany("UPDATE rules SET uses = uses + 1, updated = ? WHERE id = ?", [(now, rule) for rule in cited])
                added += 1
            if trade["status"] == "closed":
                outcome = trade_outcome(trade.get("r"))
                metrics = {key: trade.get(key) for key in ("r", "exit_reason", "exit_time", "exit_price")}
                db.execute("UPDATE records SET outcome=?, metrics=?, evaluated_at=? WHERE id=?",
                           (outcome, json.dumps(metrics), now, record_id))
                db.execute("UPDATE rule_uses SET outcome=? WHERE record_id=?", (outcome, record_id))
                closed += 1
        if closed:
            retired = _refresh_rule_stats(db, _now())
    return {"added": added, "closed": closed, "retired": retired}


def rules_for_trade(symbols, path=None, owner="claude"):
    """The trader's own active rules (to use) and candidates (to support or contradict), with their record so far."""
    with closing(connection(path)) as db:
        rows = db.execute("SELECT * FROM rules WHERE status IN ('active','candidate') AND owner=?",
                          (_owner(owner),)).fetchall()
        rules = [_with_support(db, _rule_view(row)) for row in rows]
    rules = [r for r in rules if not r["scope"].get("symbol") or r["scope"]["symbol"] in symbols]
    rules.sort(key=lambda r: (r["status"] != "active", r["source"] != "user", -(r["wins"] - r["losses"]), r["id"]))
    return rules[:MAX_CONTEXT_RULES * 2]


def rules_for_review(path=None, owner="claude"):
    """The trader's rules that are not retired, plus its ten most recently retired with the reason (for its reviewer)."""
    owner = _owner(owner)
    with closing(connection(path)) as db:
        live = [_with_support(db, _rule_view(r)) for r in db.execute("SELECT * FROM rules WHERE status != 'retired' AND owner=? ORDER BY id",
                                                  (owner,))]
        retired = [_with_support(db, _rule_view(r)) | {"retired_reason": r["retired_reason"]} for r in db.execute(
            "SELECT * FROM rules WHERE status = 'retired' AND owner=? ORDER BY updated DESC LIMIT 10", (owner,))]
    return live + retired


def trade_evidence(limit=30, path=None, owner="claude"):
    """Finished records of the trader's own trades and of practice, newest first: what its reviewer reads."""
    with closing(connection(path)) as db:
        rows = db.execute(
            """SELECT id,kind,symbol,side,entry_time,entry_price,sl,tp,rationale,used_rules,outcome,metrics
               FROM records WHERE outcome IS NOT NULL AND kind IN (?,'practice') ORDER BY entry_time DESC LIMIT ?""",
            (OWN_KIND[_owner(owner)], limit)).fetchall()
    evidence = []
    for row in rows:
        metrics = json.loads(row["metrics"] or "{}")
        evidence.append({**{k: row[k] for k in ("id", "kind", "symbol", "side", "entry_time", "entry_price", "sl", "tp",
                                                "outcome")},
                         "r": metrics.get("r"), "exit_reason": metrics.get("exit_reason"),
                         "used_rules": json.loads(row["used_rules"]), "rationale": (row["rationale"] or "")[:400]})
    return evidence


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
        # Trade records get their outcome from the virtual account (sync_trades), not from the 24h window.
        pending = db.execute("SELECT * FROM records WHERE outcome IS NULL AND kind IN (?,?)", LEGACY_KINDS).fetchall()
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
        reason = reason or _evidence_against(db, rule)
        if not reason and rule["status"] == "active" and \
                net_support(db, json.loads(rule["support_ids"]), rule["owner"], rule)["weight"] < ADOPT_SUPPORT:
            db.execute("UPDATE rules SET status='candidate', updated=? WHERE id=?", (now.isoformat(), rule["id"]))
        if reason:
            db.execute("UPDATE rules SET status='retired', retired_reason=?, updated=? WHERE id=?",
                       (reason, now.isoformat(), rule["id"]))
            retired.append(rule["id"])
    return retired


def _evidence_against(db, rule):
    """Why the counterexamples or the skips retire a rule, or None."""
    against = support_detail(db, json.loads(rule["contra_ids"]), rule["owner"])["weight"]
    support = support_detail(db, json.loads(rule["support_ids"]), rule["owner"])["weight"]
    if against >= CONTRA_RETIRE and against >= support:
        return f"反例{against:g}件分が裏付け{support:g}件分以上"
    skips = skip_detail(db, rule["id"], rule["owner"])
    if skips["moves"] >= SKIP_RETIRE_MOVES and skips["r"] >= SKIP_RETIRE_R:
        return f"この経験則で見送った{skips['moves']}件は、注文していれば合計{skips['r']:+.1f}R"
    return None


def refresh_rules(path=None):
    """Judge the rules again (after what-ifs finished). Returns the retired ids."""
    with LOCK, closing(connection(path)) as db, db:
        return _refresh_rule_stats(db, _now())


# ---- rules ---------------------------------------------------------------------------------

def whatif_weight(row):
    """What one what-if can add to a rule on its own."""
    return WHATIF_SUPPORT if row["origin"] in WHATIF_ORIGINS and row["status"] == "closed" and row["r"] else 0.0


def _span(start, end):
    first = as_time(start)
    last = as_time(end) or first
    return first, max(last, first + SAME_MOVE)


def support_detail(db, ids, owner):
    """{"weight", "records", "whatifs"} of a rule's support ids. A real record is 1, a what-if WHATIF_SUPPORT; what
    ran on the same move (same symbol and side, overlapping time) as one already counted adds nothing."""
    counted, records, whatifs = [], 0, 0
    ids = list(dict.fromkeys(i for i in ids if isinstance(i, str)))
    trades = []
    for support in ids:
        if support.startswith("IF:"):
            continue
        row = db.execute("SELECT symbol,side,entry_time,metrics FROM records WHERE id=?", (support,)).fetchone()
        if row is None or not as_time(row["entry_time"]):
            records += 1  # a graded forecast line: no trade to compare with
            continue
        trades.append((*_span(row["entry_time"], json.loads(row["metrics"] or "{}").get("exit_time")), row["symbol"], row["side"]))
    for start, end, symbol, side in sorted(trades):
        if any(s == symbol and d == side and start < e and b < end for s, d, b, e in counted):
            continue
        counted.append((symbol, side, start, end))
        records += 1
    rows = [db.execute("SELECT * FROM whatifs WHERE id=? AND owner=?", (i, owner)).fetchone()
            for i in ids if i.startswith("IF:")]
    for row in sorted((r for r in rows if r is not None and whatif_weight(r)), key=lambda r: r["filled_at"]):
        start, end = _span(row["filled_at"], row["exit_at"])
        if any(s == row["symbol"] and d == row["side"] and start < e and b < end for s, d, b, e in counted):
            continue
        counted.append((row["symbol"], row["side"], start, end))
        whatifs += 1
    return {"weight": records + WHATIF_SUPPORT * whatifs, "records": records, "whatifs": whatifs}


def net_support(db, ids, owner, rule=None):
    """support_detail without the evidence that already carries another adopted AI rule of this owner, plus "shared":
    how many ids that took away. Between two adopted rules the one with more evidence (then the older) keeps it."""
    ids = list(dict.fromkeys(i for i in ids if isinstance(i, str)))
    def rank(weight, row):
        return (-weight, row["created"], row["id"])
    own = rank(support_detail(db, ids, owner)["weight"], rule) if rule is not None and rule["status"] == "active" else None
    taken = set()
    for other in db.execute("SELECT * FROM rules WHERE owner=? AND source='ai' AND status='active'", (owner,)).fetchall():
        if rule is not None and other["id"] == rule["id"]:
            continue
        theirs = json.loads(other["support_ids"])
        if own is None or rank(support_detail(db, theirs, owner)["weight"], other) < own:
            taken.update(theirs)
    left = [i for i in ids if i not in taken]
    return {**support_detail(db, left, owner), "shared": len(ids) - len(left)}


def skip_detail(db, rule_id, owner):
    """Every plan the trader wrote while skipping because of this rule: {"plans", "unfilled", "moves", "right",
    "missed", "r"}. moves/right/missed/r count each independent move once (its first plan)."""
    rows = [r for r in db.execute("SELECT * FROM whatifs WHERE owner=? AND origin='plan' AND used_rules LIKE ?",
                                  (owner, f'%"{rule_id}"%'))]
    counted, total = [], {"plans": len(rows), "unfilled": sum(r["status"] == "expired" for r in rows),
                          "moves": 0, "right": 0, "missed": 0, "r": 0.0}
    for row in sorted((r for r in rows if whatif_weight(r)), key=lambda r: r["filled_at"]):
        start, end = _span(row["filled_at"], row["exit_at"])
        if any(s == row["symbol"] and d == row["side"] and start < e and b < end for s, d, b, e in counted):
            continue
        counted.append((row["symbol"], row["side"], start, end))
        total["moves"] += 1
        total["right" if row["r"] < 0 else "missed"] += 1
        total["r"] = round(total["r"] + row["r"], 2)
    return total


def _with_support(db, rule):
    row = db.execute("SELECT * FROM rules WHERE id=?", (rule["id"],)).fetchone()
    ids = rule.pop("support_ids")
    detail = net_support(db, ids, rule["owner"], row) if rule["source"] == "ai" else {**support_detail(db, ids, rule["owner"]), "shared": 0}
    against = support_detail(db, rule.pop("contra_ids"), rule["owner"])
    return {**rule, "support": detail["weight"], "support_records": detail["records"], "support_whatifs": detail["whatifs"],
            "support_shared": detail["shared"], "against": against["weight"], "skips": skip_detail(db, rule["id"], rule["owner"])}


def _adopted(db, supports, against, owner, rule=None):
    support = net_support(db, supports, owner, rule)["weight"]
    return support >= ADOPT_SUPPORT and support >= ADOPT_RATIO * support_detail(db, against, owner)["weight"]


def _clean_scope(scope):
    return {k: str(v)[:80] for k, v in (scope if isinstance(scope, dict) else {}).items()
            if k in ("symbol", "frame", "side", "situation") and v}


def _rule_id(source, statement, owner):
    # Claude keeps the original IDs (UR/AR + hash); Codex rules get a C prefix and their own hash, so the
    # same statement can live in both memories.
    base = _hash(source, statement) if owner == "claude" else _hash(source, statement, owner)
    return ("" if owner == "claude" else "C") + ("UR" if source == "user" else "AR") + base[:8]


def add_candidate(statement, scope, support_ids, path=None, owner="claude"):
    """A lesson from a missed move whose order was replayed and worked: always a candidate. Returns its id or None."""
    statement, now = str(statement or "").strip()[:600], _now().isoformat()
    if not statement:
        return None
    rule_id = _rule_id("ai", statement, _owner(owner))
    with LOCK, closing(connection(path)) as db, db:
        added = db.execute(
            """INSERT OR IGNORE INTO rules(id,source,statement,scope,status,support_ids,created,updated,owner)
               VALUES(?,'ai',?,?,'candidate',?,?,?,?)""",
            (rule_id, statement, json.dumps(_clean_scope(scope), ensure_ascii=False), json.dumps(support_ids), now, now,
             owner)).rowcount
    return rule_id if added else None


def _rule_view(row):
    return {"id": row["id"], "source": row["source"], "status": row["status"], "statement": row["statement"],
            "scope": json.loads(row["scope"]), "wins": row["wins"], "losses": row["losses"], "uses": row["uses"],
            "support_ids": json.loads(row["support_ids"]), "contra_ids": json.loads(row["contra_ids"]),
            "owner": row["owner"] if "owner" in row.keys() else "claude"}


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
               FROM records WHERE outcome IS NOT NULL AND evaluated_at >= ? AND kind IN (?,?)
               ORDER BY entry_time DESC LIMIT 80""", (since, *LEGACY_KINDS))]
        forecasts = [dict(r) for r in db.execute(
            """SELECT id,symbol,side,issued,deadline,line,outcome,feedback FROM forecasts
               WHERE outcome IS NOT NULL AND reviewed >= ? ORDER BY reviewed DESC LIMIT 40""", (since,))]
        rules = [_with_support(db, _rule_view(r)) for r in db.execute(
            "SELECT * FROM rules WHERE status != 'retired' ORDER BY id")]
    for record in records:
        record["used_rules"] = json.loads(record["used_rules"])
        record["metrics"] = json.loads(record["metrics"] or "{}")
    for forecast in forecasts:
        forecast["line"] = json.loads(forecast["line"])
    return {"since_last_review": last["reviewed"] if last else None, "records": records,
            "forecasts": forecasts, "rules": rules}


def apply_review(material, output, engine=None, path=None, owner="claude"):
    """Apply the reviewer's proposals with the adoption rules enforced here, not by the model.

    New rules belong to `owner`; updates and retirements only touch that owner's rules."""
    owner = _owner(owner)
    evidence = {r["id"]: r for r in material["records"]} | {f["id"]: f for f in material["forecasts"]}
    user_ids = {r["id"] for r in material["records"] if r["kind"] in USER_KINDS}
    # 2026-12-07: the trader's decisions (skips included, with the price afterwards) may start an AI rule as a
    # candidate only. They have no R, so they never count as support: adoption still needs ADOPT_SUPPORT records.
    decision_ids = set(material.get("decisions", []))
    now = _now().isoformat()
    added, activated, retired, ignored = [], [], [], []
    with LOCK, closing(connection(path)) as db, db:
        rules = {row["id"]: row for row in db.execute("SELECT * FROM rules WHERE owner=?", (owner,))}
        taken = {row["id"] for row in db.execute("SELECT id FROM rules")}
        # Finished what-ifs of this owner may support an AI rule (support_detail decides how much they count).
        whatifs = {row["id"] for row in db.execute(
            "SELECT id FROM whatifs WHERE owner=? AND status IN ('closed','expired')", (owner,))}
        for proposal in output.get("newRules", []):
            statement = str(proposal.get("statement", "")).strip()[:600]
            source = proposal.get("source")
            against = [i for i in dict.fromkeys(proposal.get("contradictIds") or []) if i in evidence or i in whatifs]
            supports = [i for i in dict.fromkeys(proposal.get("supportIds", []))
                        if (i in evidence or (source == "ai" and i in whatifs)) and i not in against]
            from_decisions = source == "ai" and any(i in decision_ids for i in proposal.get("supportIds", []))
            if not statement or source not in ("ai", "user") or not (supports or from_decisions):
                ignored.append(statement[:40])
                continue
            if source == "user" and not set(supports) & user_ids:
                ignored.append(statement[:40])  # user rules must come from the user's own arrows
                continue
            scope = _clean_scope(proposal.get("scope"))
            rule_id = _rule_id(source, statement, owner)
            if rule_id in taken:
                continue
            status = "active" if source == "user" or _adopted(db, supports, against, owner) else "candidate"
            db.execute("""INSERT INTO rules(id,source,statement,scope,status,support_ids,contra_ids,created,updated,owner)
                          VALUES(?,?,?,?,?,?,?,?,?,?)""",
                       (rule_id, source, statement, json.dumps(scope, ensure_ascii=False), status,
                        json.dumps(supports), json.dumps(against), now, now, owner))
            taken.add(rule_id)
            added.append(rule_id)
            if status == "active":
                activated.append(rule_id)
        for update in output.get("updates", []):
            row = rules.get(update.get("ruleId"))
            if row is None or row["status"] == "retired":
                continue
            # One id is either for or against: what the reviewer says now wins, and against wins over for.
            new_against = [i for i in update.get("contradictIds") or [] if i in evidence or i in whatifs]
            new_support = [i for i in update.get("supportIds", []) if i not in new_against
                           and (i in evidence or (row["source"] == "ai" and i in whatifs))]
            supports = [i for i in dict.fromkeys(json.loads(row["support_ids"]) + new_support) if i not in new_against]
            against = [i for i in dict.fromkeys(json.loads(row["contra_ids"]) + new_against) if i not in new_support]
            status = row["status"]
            if status == "candidate" and _adopted(db, supports, against, owner, row):
                status = "active"
                activated.append(row["id"])
            db.execute("UPDATE rules SET support_ids=?, contra_ids=?, status=?, updated=? WHERE id=?",
                       (json.dumps(supports), json.dumps(against), status, now, row["id"]))
        for proposal in output.get("retire", []):
            row = rules.get(proposal.get("ruleId"))
            if row is None or row["source"] != "ai" or row["status"] == "retired":
                continue  # user rules are never retired automatically
            db.execute("UPDATE rules SET status='retired', retired_reason=?, updated=? WHERE id=?",
                       (("AIの振り返り: " + str(proposal.get("reason", "")))[:300], now, row["id"]))
            retired.append(row["id"])
        retired += _refresh_rule_stats(db, _now())
        activated = [i for i in activated if i not in retired]
        summary = {"owner": owner, "added": added, "activated": activated, "retired": retired, "ignored": len(ignored),
                   "records": len(material["records"]), "forecasts": len(material["forecasts"])}
        db.execute("INSERT INTO reviews(reviewed, engine, summary) VALUES(?,?,?)",
                   (now, engine, json.dumps(summary, ensure_ascii=False)))
    return summary


def summary_markdown(path=None):
    """Human-readable list of rules and recent records for docker-shared/log/experience-rules.md."""
    with closing(connection(path)) as db:
        rules = [_with_support(db, _rule_view(r)) | {"reason": r["retired_reason"]} for r in db.execute("SELECT * FROM rules ORDER BY status, id")]
        counts = {r["outcome"] or "未評価": r["n"] for r in db.execute(
            "SELECT outcome, count(*) n FROM records GROUP BY outcome")}
        kinds = {r["kind"]: r["n"] for r in db.execute("SELECT kind, count(*) n FROM records GROUP BY kind")}
        last = db.execute("SELECT reviewed, engine, summary FROM reviews ORDER BY id DESC LIMIT 1").fetchone()
    label = {"active": "採用中", "candidate": "候補", "retired": "引退"}
    lines = ["# FX Analyzer 経験則", "",
             f"更新: {_now().astimezone(timezone(timedelta(hours=9))).strftime('%Y-%m-%d %H:%M JST')}", "",
             "## 記録", "",
             f"- AIの判断: {kinds.get('ai_decision', 0)}件 / ユーザーの矢印: {kinds.get('user_arrow', 0)}件"
             f" / AIの仮想トレード: Claude {kinds.get('ai_trade', 0)}件・Codex {kinds.get('codex_trade', 0)}件"
             f" / 練習: {kinds.get('practice', 0)}件",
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
            lines.append(f"  - 範囲: {scope or '全般'} / 裏付け {r['support']}件分・反例 {r['against']}件分 / 使用 {r['uses']}回・成功 {r['wins']}・失敗 {r['losses']}"
                         + (f" / 引退理由: {r['reason']}" if r.get("reason") else ""))
        lines.append("")
    return "\n".join(lines)
