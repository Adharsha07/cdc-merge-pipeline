"""Plain-text demo output."""

from __future__ import annotations

from .experiment import DemoReport


def _yes(flag: bool) -> str:
    return "yes" if flag else "NO"


def format_report(r: DemoReport) -> str:
    d = r.disorder
    out = [
        f"CDC merge demo: {r.n_events} source changes -> {d['delivered']} delivered in {r.n_batches} micro-batches",
        f"  duplicates {d['duplicates']} (incl. one redelivered batch) | "
        f"{d['late_for_key']} events arrived after a newer change to the same key",
        f"  source table ends with {r.truth_rows} live customers",
        "",
        f"  {'strategy':<44} {'correct':>8} {'missing':>8} {'zombie':>7} {'stale':>6}",
        "  " + "-" * 77,
    ]
    for s in r.strategies:
        df = s.diff
        out.append(f"  {s.name:<44} {df.matching:>8} {len(df.missing):>8} {len(df.resurrected):>7} {len(df.stale):>6}")
    out += [
        "  zombie = deleted in the source but still in the target; stale = row present with old values",
        "",
        "Full pipeline guarantees",
        f"  replay every batch again, table unchanged:        {_yes(r.rerun_same)}",
        f"  crash mid-merge then retry, same table:           {_yes(r.crash_recovered)}",
        f"  batches delivered in random order, same table:    {_yes(r.shuffled_same)}",
        f"  older changes collapsed inside a batch:           {r.collapsed}",
        f"  late changes refused by the LSN guard:            {r.stale_skipped}",
        "",
        "Tombstone retention (late updates arrive after tombstones are purged)",
        f"  purge everything right away: {r.early_purge_resurrected} deleted customers come back",
        f"  purge only below (max LSN - max lateness): {r.safe_purge_resurrected} come back",
    ]
    return "\n".join(out)
