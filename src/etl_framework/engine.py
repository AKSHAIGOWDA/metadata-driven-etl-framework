"""Dynamic table ingestion engine with validation, retries, watermarks, and audit logs."""

import csv
from datetime import datetime, timezone
import logging
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Callable, Dict, List, Optional

from src.etl_framework.config_loader import TableConfig

logger = logging.getLogger("metadata_etl")
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _safe_ident(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name}")
    return name


class MetadataETLEngine:
    def __init__(self, db_path: str) -> None:
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self._init_control_tables()

    def _init_control_tables(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS etl_watermarks (
                table_name TEXT PRIMARY KEY,
                watermark_value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS etl_audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                table_name TEXT NOT NULL,
                status TEXT NOT NULL,
                rows_processed INTEGER NOT NULL,
                attempt INTEGER NOT NULL,
                error_message TEXT,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def _get_watermark(self, table_name: str) -> Optional[str]:
        row = self.conn.execute(
            "SELECT watermark_value FROM etl_watermarks WHERE table_name = ?",
            (table_name,),
        ).fetchone()
        return row["watermark_value"] if row else None

    def _set_watermark(self, table_name: str, value: str) -> None:
        self.conn.execute(
            """
            INSERT INTO etl_watermarks (table_name, watermark_value)
            VALUES (?, ?)
            ON CONFLICT(table_name) DO UPDATE SET watermark_value = excluded.watermark_value
            """,
            (table_name, value),
        )
        self.conn.commit()

    def _write_audit(
        self,
        run_id: str,
        table_name: str,
        status: str,
        rows_processed: int,
        attempt: int,
        started_at: str,
        error_message: Optional[str] = None,
    ) -> None:
        finished_at = datetime.now(timezone.utc).isoformat()
        self.conn.execute(
            """
            INSERT INTO etl_audit_log (
                run_id, table_name, status, rows_processed, attempt, error_message, started_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (run_id, table_name, status, rows_processed, attempt, error_message, started_at, finished_at),
        )
        self.conn.commit()

    @staticmethod
    def validate_rows(rows: List[Dict[str, str]], validations: Dict[str, List[str]]) -> None:
        for idx, row in enumerate(rows):
            for col in validations.get("not_null", []):
                if row.get(col) is None or str(row.get(col)).strip() == "":
                    raise ValueError(f"Row {idx} failed not_null on '{col}'")
            for col in validations.get("positive", []):
                if float(row[col]) <= 0:
                    raise ValueError(f"Row {idx} failed positive check on '{col}'")

    def _ensure_table(self, table_name: str, columns: List[str], primary_key: str) -> None:
        safe_tbl = _safe_ident(table_name)
        safe_pk = _safe_ident(primary_key)
        col_defs = ", ".join(
            f"{_safe_ident(c)} TEXT PRIMARY KEY" if c == safe_pk else f"{_safe_ident(c)} TEXT"
            for c in columns
        )
        self.conn.execute(f"CREATE TABLE IF NOT EXISTS {safe_tbl} ({col_defs})")
        self.conn.commit()

    def process_table(
        self,
        cfg: TableConfig,
        run_id: str,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> int:
        started_at = datetime.now(timezone.utc).isoformat()
        last_err: Optional[Exception] = None

        for attempt in range(1, cfg.max_retries + 2):
            try:
                rows = self._read_incremental_csv(cfg)
                self.validate_rows(rows, cfg.validations)

                if rows:
                    columns = list(rows[0].keys())
                    self._ensure_table(cfg.name, columns, cfg.primary_key)
                    safe_tbl = _safe_ident(cfg.name)
                    cols_sql = ", ".join(_safe_ident(c) for c in columns)
                    placeholders = ", ".join("?" for _ in columns)
                    for r in rows:
                        self.conn.execute(
                            f"INSERT OR REPLACE INTO {safe_tbl} ({cols_sql}) VALUES ({placeholders})",
                            [r[c] for c in columns],
                        )
                    self.conn.commit()
                    max_wm = max(r[cfg.watermark_column] for r in rows)
                    self._set_watermark(cfg.name, max_wm)

                self._write_audit(run_id, cfg.name, "SUCCESS", len(rows), attempt, started_at)
                return len(rows)
            except Exception as exc:
                last_err = exc
                logger.warning("Table %s attempt %d failed: %s", cfg.name, attempt, exc)
                if attempt <= cfg.max_retries:
                    sleep_fn(0.05 * attempt)

        self._write_audit(run_id, cfg.name, "FAILED", 0, cfg.max_retries + 1, started_at, str(last_err))
        raise RuntimeError(f"Table {cfg.name} failed after retries: {last_err}")

    def _read_incremental_csv(self, cfg: TableConfig) -> List[Dict[str, str]]:
        path = Path(cfg.source_path)
        if not path.exists():
            raise FileNotFoundError(f"Missing source CSV: {cfg.source_path}")
        wm = self._get_watermark(cfg.name)
        rows: List[Dict[str, str]] = []
        with path.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                if wm and row[cfg.watermark_column] <= wm:
                    continue
                rows.append(row)
        return rows

    def run_all(self, configs: List[TableConfig]) -> Dict[str, Any]:
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        processed: Dict[str, int] = {}
        for cfg in configs:
            processed[cfg.name] = self.process_table(cfg, run_id=run_id)
        return {"run_id": run_id, "tables": processed}

    def close(self) -> None:
        self.conn.close()
