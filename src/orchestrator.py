# Open-data incremental ELT / CDC pipeline.
# Synthetic public-library branch data demonstrates dependency order, retries,
# idempotency, incremental watermarks, deletes, and schema-drift handling.

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


@dataclass
class Task:
    name: str
    dependencies: tuple[str, ...]
    func: Callable[[], dict]
    retries: int = 2


def topological_sort(tasks: list[Task]) -> list[Task]:
    by_name = {task.name: task for task in tasks}
    visited: set[str] = set()
    visiting: set[str] = set()
    ordered: list[Task] = []

    def visit(task: Task) -> None:
        if task.name in visited:
            return
        if task.name in visiting:
            raise ValueError(f"Cycle detected at task {task.name}")
        visiting.add(task.name)
        for dependency in task.dependencies:
            visit(by_name[dependency])
        visiting.remove(task.name)
        visited.add(task.name)
        ordered.append(task)

    for task in tasks:
        visit(task)
    return ordered


def run_tasks(tasks: list[Task]) -> list[dict]:
    results = []
    for task in topological_sort(tasks):
        attempts = 0
        while True:
            attempts += 1
            try:
                output = task.func()
                results.append(
                    {"task": task.name, "status": "success", "attempts": attempts, "output": output}
                )
                break
            except Exception as exc:
                if attempts > task.retries:
                    results.append(
                        {"task": task.name, "status": "failed", "attempts": attempts, "error": str(exc)}
                    )
                    raise
    return results


def read_csv(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        return list(reader.fieldnames or []), list(reader)


def file_hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class OpenDataPipeline:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.db_path) as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS run_ledger (
                    source_file TEXT PRIMARY KEY,
                    file_hash TEXT NOT NULL,
                    rows_applied INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS branch_current (
                    branch_id TEXT PRIMARY KEY,
                    branch_name TEXT,
                    neighbourhood TEXT,
                    weekly_open_hours REAL,
                    wheelchair_accessible TEXT,
                    updated_at TEXT
                );
                CREATE TABLE IF NOT EXISTS pipeline_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )

    def _ensure_columns(self, conn: sqlite3.Connection, columns: list[str]) -> list[str]:
        existing = {row[1] for row in conn.execute("PRAGMA table_info(branch_current)")}
        added = []
        for column in columns:
            if column not in existing and column not in {"operation"}:
                conn.execute(f'ALTER TABLE branch_current ADD COLUMN "{column}" TEXT')
                added.append(column)
        return added

    def apply_snapshot(self, source_path: Path) -> dict:
        digest = file_hash(source_path)
        with sqlite3.connect(self.db_path) as conn:
            previous = conn.execute(
                "SELECT file_hash FROM run_ledger WHERE source_file = ?", (source_path.name,)
            ).fetchone()
            if previous and previous[0] == digest:
                return {"source": source_path.name, "status": "skipped_idempotent", "rows_applied": 0}

            columns, rows = read_csv(source_path)
            added_columns = self._ensure_columns(conn, columns)
            applied = 0
            max_updated = None
            for row in rows:
                operation = row.get("operation", "upsert").lower()
                if operation == "delete":
                    conn.execute("DELETE FROM branch_current WHERE branch_id = ?", (row["branch_id"],))
                else:
                    existing = {
                        item[1] for item in conn.execute("PRAGMA table_info(branch_current)")
                    }
                    fields = [
                        "branch_id",
                        "branch_name",
                        "neighbourhood",
                        "weekly_open_hours",
                        "wheelchair_accessible",
                        "updated_at",
                        "wifi_available",
                    ]
                    fields = [field for field in fields if field in existing]
                    values = [
                        float(row[field])
                        if field == "weekly_open_hours" and row.get(field)
                        else row.get(field)
                        for field in fields
                    ]
                    placeholders = ", ".join("?" for _ in fields)
                    updates = ", ".join(
                        f"{field} = excluded.{field}" for field in fields if field != "branch_id"
                    )
                    conn.execute(
                        f"INSERT INTO branch_current ({', '.join(fields)}) "
                        f"VALUES ({placeholders}) "
                        f"ON CONFLICT(branch_id) DO UPDATE SET {updates}",
                        values,
                    )
                applied += 1
                if row.get("updated_at"):
                    max_updated = max(max_updated or row["updated_at"], row["updated_at"])

            if max_updated:
                conn.execute(
                    "INSERT INTO pipeline_state VALUES ('watermark_updated_at', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (max_updated,),
                )
            conn.execute(
                "INSERT INTO run_ledger VALUES (?, ?, ?) "
                "ON CONFLICT(source_file) DO UPDATE SET file_hash = excluded.file_hash, "
                "rows_applied = excluded.rows_applied",
                (source_path.name, digest, applied),
            )
            return {
                "source": source_path.name,
                "status": "applied",
                "rows_applied": applied,
                "added_columns": added_columns,
                "watermark_updated_at": max_updated,
            }

    def publish_mart(self) -> dict:
        with sqlite3.connect(self.db_path) as conn:
            self._ensure_columns(conn, ["wifi_available"])
            conn.executescript(
                """
                DROP VIEW IF EXISTS mart_branch_access;
                CREATE VIEW mart_branch_access AS
                SELECT neighbourhood,
                       COUNT(*) AS branches,
                       ROUND(AVG(weekly_open_hours), 2) AS avg_weekly_open_hours,
                       SUM(CASE WHEN wheelchair_accessible = 'yes' THEN 1 ELSE 0 END) AS accessible_branches,
                       SUM(CASE WHEN wifi_available = 'yes' THEN 1 ELSE 0 END) AS wifi_branches
                FROM branch_current
                GROUP BY neighbourhood;
                """
            )
            conn.row_factory = sqlite3.Row
            rows = [dict(row) for row in conn.execute("SELECT * FROM mart_branch_access ORDER BY neighbourhood")]
            count = conn.execute("SELECT COUNT(*) FROM branch_current").fetchone()[0]
        return {"current_branches": count, "mart": rows}


def run(root: Path) -> dict:
    db_path = root / "output/open_data.sqlite"
    if db_path.exists():
        db_path.unlink()
    pipeline = OpenDataPipeline(db_path)
    flaky_state = {"attempts": 0}

    def flaky_extract() -> dict:
        flaky_state["attempts"] += 1
        if flaky_state["attempts"] == 1:
            raise RuntimeError("Simulated transient source timeout")
        return {"status": "source_ready"}

    tasks = [
        Task("extract_open_data", (), flaky_extract, retries=2),
        Task(
            "apply_initial_snapshot",
            ("extract_open_data",),
            lambda: pipeline.apply_snapshot(root / "data/branches_v1.csv"),
        ),
        Task(
            "apply_cdc_update",
            ("apply_initial_snapshot",),
            lambda: pipeline.apply_snapshot(root / "data/branches_v2_cdc.csv"),
        ),
        Task(
            "replay_cdc_update_idempotency_check",
            ("apply_cdc_update",),
            lambda: pipeline.apply_snapshot(root / "data/branches_v2_cdc.csv"),
        ),
        Task(
            "publish_access_mart",
            ("replay_cdc_update_idempotency_check",),
            pipeline.publish_mart,
        ),
    ]
    result = {"tasks": run_tasks(tasks)}
    (root / "output/run_report.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    print(json.dumps(run(args.root), indent=2))


if __name__ == "__main__":
    main()
