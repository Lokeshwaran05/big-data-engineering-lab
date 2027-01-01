"""Where measurements are kept: one DuckDB table with a row per repeat."""

from __future__ import annotations

import json
import os
import platform
import shutil
import tempfile
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

_TABLE = """
CREATE TABLE IF NOT EXISTS results (
    run VARCHAR, started TIMESTAMPTZ, machine VARCHAR, kind VARCHAR, test VARCHAR,
    records BIGINT, bytes BIGINT, parallel INTEGER, repeat INTEGER, seconds DOUBLE, detail JSON
)
"""
_MEDIANS = """
SELECT kind, test, records, parallel, count(*) AS runs, median(seconds) AS seconds,
       records / median(seconds) AS per_second, max(bytes) / median(seconds) / 1e6 AS mb_per_second,
       max(CAST(detail ->> 'disk_gb' AS DOUBLE)) AS disk_gb, arg_min(detail, seconds) AS detail
FROM results WHERE run = $1 OR $1 IS NULL
GROUP BY kind, test, records, parallel ORDER BY kind, test, records, parallel
"""


class DiskUse:
    """Record the most disk space that was in use at once, beyond what was used at the start."""

    def __enter__(self) -> DiskUse:
        self._folder = tempfile.gettempdir()
        self._start = self._lowest = shutil.disk_usage(self._folder).free
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()
        return self

    def _watch(self) -> None:
        while not self._done.wait(0.25):
            self._lowest = min(self._lowest, shutil.disk_usage(self._folder).free)

    def __exit__(self, *_: object) -> None:
        self._done.set()
        self._thread.join()
        self.gigabytes = round((self._start - self._lowest) / 1e9, 2)


class Results:
    def __init__(self, path: Path, repeats: int = 3) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.database = duckdb.connect(str(path))
        self.database.execute(_TABLE)
        self.repeats = repeats
        self.run = uuid.uuid4().hex[:8]
        self.machine = f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPUs"

    def add(
        self,
        kind: str,
        test: str,
        records: int,
        seconds: float,
        *,
        parallel: int = 1,
        size: int | None = None,
        repeat: int = 1,
        **detail: Any,
    ) -> None:
        """Save one measurement at once, so that a later crash does not lose it."""
        self.database.execute(
            "INSERT INTO results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                self.run,
                datetime.now(UTC),
                self.machine,
                kind,
                test,
                records,
                size,
                parallel,
                repeat,
                seconds,
                json.dumps(detail),
            ],
        )
        rate = f"{records / seconds:>14,.0f} records/s"
        print(f"{kind} {test}: {records:,} x{parallel} {seconds:.2f} s {rate} {detail or ''}")

    def measure(
        self,
        kind: str,
        test: str,
        records: int,
        action: Callable[[], float | None],
        *,
        prepare: Callable[[], None] | None = None,
        **about: Any,
    ) -> None:
        """Time an action several times. It may return its own time, to leave out preparation."""
        for repeat in range(1, self.repeats + 1):
            if prepare:
                prepare()
            with DiskUse() as disk:
                start = time.perf_counter()
                own_time = action()
                seconds = own_time or time.perf_counter() - start
            about["disk_gb"] = disk.gigabytes
            self.add(kind, test, records, seconds, repeat=repeat, **about)

    def medians(self, *, everything: bool = False) -> list[dict[str, Any]]:
        run = None if everything else self.run
        rows = self.database.execute(_MEDIANS, [run])
        names = [column[0] for column in rows.description]
        return [dict(zip(names, row, strict=True)) for row in rows.fetchall()]
