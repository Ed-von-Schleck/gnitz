"""The registry of known divergences from Postgres, and of documented refusals.

`intentional.toml` is the data; this module loads and checks it. A divergence
entry names a construct the harness steers around while the entry is listed
(render.py, or the generator), so every id must be one the harness knows, and
every id it knows is inert until listed. Asking about an id the harness does
not know is a harness bug, and raises.
"""

from __future__ import annotations

import json
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

PATH = Path(__file__).with_name("intentional.toml")

# Every divergence id the harness compensates for. An entry naming any other
# id would compensate for nothing, so loading refuses it.
KNOWN_IDS = frozenset(
    {
        "evaluation-error-is-null",
        "quotient-is-double",
        "unique-checked-per-statement",
        "connective-raises-only-undecided",
    }
)


@dataclass(frozen=True)
class Divergence:
    id: str
    status: str
    construct: str
    gnitz: str
    postgres: str
    setup: tuple[str, ...]
    write: str | None  # a write gnitz takes, run before the query
    query: str
    expect_gnitz: list | None  # the rows gnitz returns, or
    expect_gnitz_error: str | None  # a substring of the error it raises


@dataclass(frozen=True)
class Refusal:
    pattern: re.Pattern
    documented_in: str


@dataclass(frozen=True)
class Registry:
    divergences: tuple[Divergence, ...]
    refusals: tuple[Refusal, ...]

    def active(self, id: str) -> bool:
        if id not in KNOWN_IDS:
            raise KeyError(f"divergence id {id!r} is not in KNOWN_IDS")
        return any(d.id == id for d in self.divergences)

    def documented(self, message: str) -> str | None:
        for r in self.refusals:
            if r.pattern.search(message):
                return r.documented_in
        return None


def load(path: Path = PATH) -> Registry:
    data = tomllib.loads(path.read_text())
    divs = []
    for d in data.get("divergence", []):
        if d["id"] not in KNOWN_IDS:
            raise ValueError(f"{path.name}: divergence {d['id']!r} has no compensation in the harness")
        if d["status"] not in ("open", "intentional"):
            raise ValueError(f"{path.name}: divergence {d['id']!r} has status {d['status']!r}")
        if d["status"] == "intentional" and not d.get("approved_on"):
            raise ValueError(f"{path.name}: intentional divergence {d['id']!r} lacks approved_on")
        w = d["witness"]
        if ("expect_gnitz" in w) == ("expect_gnitz_error" in w):
            raise ValueError(f"{path.name}: witness of {d['id']!r} needs one of expect_gnitz, expect_gnitz_error")
        divs.append(
            Divergence(
                id=d["id"],
                status=d["status"],
                construct=d["construct"],
                gnitz=d["gnitz"],
                postgres=d["postgres"],
                setup=tuple(w["setup"]),
                write=w.get("write"),
                query=w["query"],
                expect_gnitz=json.loads(w["expect_gnitz"]) if "expect_gnitz" in w else None,
                expect_gnitz_error=w.get("expect_gnitz_error"),
            )
        )
    ids = [d.id for d in divs]
    if len(ids) != len(set(ids)):
        raise ValueError(f"{path.name}: duplicate divergence id")
    refusals = tuple(Refusal(re.compile(r["pattern"]), r["documented_in"]) for r in data.get("refusal", []))
    return Registry(tuple(divs), refusals)
