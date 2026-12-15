"""SQLite storage for analysis jobs and migration from the original chart database."""

import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

ANALYSIS_SCHEMA = """
CREATE TABLE IF NOT EXISTS analysis_jobs (
 id TEXT PRIMARY KEY, source_id TEXT NOT NULL, chart_id TEXT NOT NULL, symbol TEXT NOT NULL,
 slot TEXT NOT NULL, config_version TEXT NOT NULL, status TEXT NOT NULL, request_id TEXT,
 created_at TEXT NOT NULL, started_at TEXT, finished_at TEXT, input TEXT, result TEXT,
 model TEXT, error TEXT, fingerprint TEXT, attempts INTEGER NOT NULL DEFAULT 0,
 UNIQUE(source_id,chart_id,symbol,slot,config_version));
CREATE TABLE IF NOT EXISTS ai_learning (
 id TEXT PRIMARY KEY, category TEXT NOT NULL, rule TEXT NOT NULL, evidence TEXT NOT NULL,
 origin TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS weekly_learning (
 slot TEXT PRIMARY KEY, status TEXT NOT NULL, result TEXT, error TEXT);
"""


class AnalysisStore:
    def __init__(self, path: Path):
        self.path = path

    @contextmanager
    def connection(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=10)) as conn:
            conn.row_factory = sqlite3.Row
            conn.executescript(ANALYSIS_SCHEMA)
            with conn:
                yield conn

    def migrate(self, chart_database: Path) -> None:
        if not chart_database.is_file():
            return
        with self.connection() as conn:
            conn.execute("ATTACH DATABASE ? AS charts", (str(chart_database),))
            conn.execute("BEGIN IMMEDIATE")
            if not conn.execute("SELECT 1 FROM charts.sqlite_master WHERE type='table' AND name='analysis_jobs'").fetchone():
                return
            conn.execute("INSERT OR IGNORE INTO main.analysis_jobs SELECT * FROM charts.analysis_jobs")
            if conn.execute("SELECT * FROM charts.analysis_jobs EXCEPT SELECT * FROM main.analysis_jobs").fetchone():
                raise ValueError("analysis database contains conflicting legacy jobs")
            # Commit the copy before removing the old table so a crash cannot lose both copies.
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT * FROM charts.analysis_jobs EXCEPT SELECT * FROM main.analysis_jobs").fetchone():
                raise ValueError("legacy analysis jobs changed during migration")
            conn.execute("DROP TABLE charts.analysis_jobs")
