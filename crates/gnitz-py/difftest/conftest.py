"""Session wiring for the differential test: which references run, the Postgres
cluster when one does, and the Hypothesis profile.

Knobs (environment):
  DIFFTEST_REFS      comma list of postgres, duckdb, sqlite (default duckdb,sqlite)
  DIFFTEST_DURATION  seconds to keep drawing random examples; unset, a run is
                     a fixed-seed slice
  DIFFTEST_FOLLOWER  1 runs a follower beside every example's server and holds
                     it to the references too (default 0)
"""

from __future__ import annotations

import os
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "tests"))

import pytest  # noqa: E402
import registry  # noqa: E402
from _paths import REPO_ROOT  # noqa: E402
from engines import DuckDBRef, PostgresRef, PostgresServer, Reference, SQLiteRef  # noqa: E402
from hypothesis import HealthCheck, Phase, settings  # noqa: E402
from hypothesis.database import DirectoryBasedExampleDatabase  # noqa: E402
from render import Gnitz  # noqa: E402
from report import STATS  # noqa: E402

ROOT = REPO_ROOT / "tmp" / "difftest"


@dataclass
class Config:
    registry: registry.Registry
    gnitz: Gnitz
    refs: list[Reference]
    root: Path
    settings: settings
    duration: float | None
    follower: bool


def _settings() -> tuple[settings, float | None]:
    common = dict(
        deadline=None,
        suppress_health_check=list(HealthCheck),
        print_blob=True,
    )
    duration = os.environ.get("DIFFTEST_DURATION")
    if duration is None:
        return settings(
            max_examples=60,
            stateful_step_count=30,
            derandomize=True,
            database=None,
            phases=[Phase.explicit, Phase.generate, Phase.shrink],
            **common,
        ), None
    db = DirectoryBasedExampleDatabase(str(ROOT / "hypothesis"))
    return settings(max_examples=50, stateful_step_count=40, derandomize=False, database=db, **common), float(duration)


@pytest.fixture(scope="session")
def difftest():
    reg = registry.load()
    names = [n.strip() for n in os.environ.get("DIFFTEST_REFS", "duckdb,sqlite").split(",") if n.strip()]
    if not names:
        raise ValueError("DIFFTEST_REFS names no reference engine")
    sett, duration = _settings()
    ROOT.mkdir(parents=True, exist_ok=True)
    # A finding's repro is rewritten by each failing replay, the minimal one
    # last; scripts from an earlier session would sit beside them unexplained.
    shutil.rmtree(ROOT / "repro", ignore_errors=True)
    pg_server = None
    refs: list[Reference] = []
    try:
        for n in names:
            if n == "postgres":
                pg_server = PostgresServer(REPO_ROOT / "tmp" / "difftest-pg")
                pg_server.start()
                refs.append(PostgresRef(reg, pg_server.connect()))
            elif n == "duckdb":
                refs.append(DuckDBRef(reg))
            elif n == "sqlite":
                refs.append(SQLiteRef(reg))
            else:
                raise ValueError(f"unknown reference engine {n!r}")
        follower = os.environ.get("DIFFTEST_FOLLOWER", "0") == "1"
        yield Config(reg, Gnitz(reg), refs, ROOT, sett, duration, follower)
    finally:
        for r in refs:
            if r.conn is not None:
                r.conn.close()
        if pg_server is not None:
            pg_server.stop()


def pytest_terminal_summary(terminalreporter):
    if not (STATS.views_tried or STATS.checks):
        return
    terminalreporter.section("difftest")
    for line in STATS.summary(registry.load()):
        terminalreporter.write_line(line)
