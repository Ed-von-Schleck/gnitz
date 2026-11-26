"""What a run saw: refusals by message, checks made, findings, and repro files.

A refusal is not a failure. It is counted, and sorted into documented (it
matches a pattern in intentional.toml, which cites the page) and undocumented,
which the end-of-run summary lists as documentation findings. Two floors keep
a run from passing vacuously: most generated views must be admitted, and every
example's final check must have had a reference answer to hold gnitz to.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

# The share of generated views gnitz must admit. Below it, the generator has
# drifted into shapes gnitz refuses and the run tests little.
MIN_ADMITTED = 0.6


class GnitzFinding(AssertionError):
    """gnitz answered differently from the reference."""


class HarnessFinding(AssertionError):
    """The reference engines disagree among themselves, or one rejected what
    it was given: a renderer or generator bug, not gnitz's."""


def message_class(msg: str) -> str:
    """A refusal message with its names and numbers blanked, so one rule's
    refusals count together."""
    msg = re.sub(r"'[^']*'", "'…'", msg)
    msg = re.sub(r'"[^"]*"', '"…"', msg)
    return re.sub(r"\b\d+\b", "N", msg).strip()


@dataclass
class Stats:
    views_tried: int = 0
    views_admitted: int = 0
    adhoc_tried: int = 0
    adhoc_admitted: int = 0
    checks: int = 0                  # relation comparisons with a verdict
    unjudged: int = 0                # relation comparisons no reference could answer
    abstained: Counter = field(default_factory=Counter)
    refusals: Counter = field(default_factory=Counter)   # by message class
    refusal_example: dict = field(default_factory=dict)  # class -> its first (message, SQL)

    def refused(self, msg: str, sql: str):
        key = message_class(msg)
        self.refusals[key] += 1
        self.refusal_example.setdefault(key, (msg, sql))

    def floor_failures(self) -> list[str]:
        out = []
        if self.views_tried and self.views_admitted / self.views_tried < MIN_ADMITTED:
            out.append(f"gnitz admitted {self.views_admitted}/{self.views_tried} generated views, "
                       f"under the {MIN_ADMITTED:.0%} floor: the generator has drifted into refused shapes")
        if self.checks == 0:
            out.append("no comparison had a reference answer: the run checked nothing")
        return out

    def summary(self, registry) -> list[str]:
        lines = [
            f"views admitted {self.views_admitted}/{self.views_tried}, "
            f"plain SELECTs admitted {self.adhoc_admitted}/{self.adhoc_tried}, "
            f"comparisons {self.checks} (+{self.unjudged} no reference could answer)",
        ]
        if self.abstained:
            lines.append("reference abstentions: " + ", ".join(f"{k} {v}" for k, v in sorted(self.abstained.items())))
        open_ = [d for d in registry.divergences if d.status == "open"]
        if open_:
            lines.append("open divergences from Postgres (bugs, compensated in the references):")
            lines += [f"  {d.id}: {d.construct}; gnitz {d.gnitz}; Postgres {d.postgres}" for d in open_]
        doc = {k: registry.documented(msg) for k, (msg, _) in self.refusal_example.items()}
        by_count = sorted(self.refusals, key=lambda k: -self.refusals[k])
        if undocumented := [k for k in by_count if not doc[k]]:
            lines.append("UNDOCUMENTED refusals (documentation findings):")
            for k in undocumented:
                lines.append(f"  {self.refusals[k]:5}  {k}")
                lines.append(f"         e.g. {self.refusal_example[k][1]}")
        if documented := [k for k in by_count if doc[k]]:
            lines.append("documented refusals:")
            lines += [f"  {self.refusals[k]:5}  {k}  [{doc[k]}]" for k in documented]
        return lines


STATS = Stats()


def write_repro(root: Path, kind: str, history: list[dict], engines: list[str]) -> list[Path]:
    """One SQL script per engine replaying the example up to the failure."""
    root.mkdir(parents=True, exist_ok=True)
    out = []
    for eng in engines:
        p = root / f"{kind}.{eng}.sql"
        lines = [f"-- difftest repro ({kind}), {eng} dialect"]
        for step in history:
            s = step.get(eng)
            if s is None:
                lines.append(f"-- [{eng} sat this out]")
            else:
                lines.append(s.rstrip(";") + ";")
        p.write_text("\n".join(lines) + "\n")
        out.append(p)
    return out
