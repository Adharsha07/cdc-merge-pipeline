import json

import pytest

from cdcmerge.cli import main
from cdcmerge.delivery import DeliveryConfig
from cdcmerge.experiment import run_demo
from cdcmerge.report import format_report


def test_full_pipeline_exact(demo):
    full = demo.strategies[-1]
    assert full.diff.ok
    assert full.diff.matching == demo.truth_rows


def test_each_rule_matters(demo):
    errors = [s.diff.errors for s in demo.strategies]
    assert errors[0] > errors[1] > errors[2] > errors[3] == 0


def test_naive_has_every_kind_of_error(demo):
    d = demo.strategies[0].diff
    assert d.missing and d.resurrected and d.stale


def test_no_guard_leaves_stale_rows(demo):
    assert demo.strategies[1].diff.stale


def test_hard_deletes_leave_zombies_only(demo):
    d = demo.strategies[2].diff
    assert d.resurrected and not d.stale and not d.missing


def test_guarantees(demo):
    assert demo.rerun_same and demo.crash_recovered and demo.shuffled_same


def test_guard_and_collapse_counts(demo):
    assert demo.stale_skipped > 0
    assert demo.collapsed > 0


def test_tombstone_retention(demo):
    assert demo.early_purge_resurrected > 0
    assert demo.safe_purge_resurrected == 0


def test_report_text(demo):
    text = format_report(demo)
    for s in demo.strategies:
        assert s.name in text
    assert "NO" not in text


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_full_pipeline_exact_on_other_seeds(seed):
    r = run_demo(3000, seed, DeliveryConfig(seed=seed, batch_size=150))
    assert r.strategies[-1].diff.ok
    assert r.rerun_same and r.shuffled_same and r.crash_recovered


def test_tiny_batches_and_heavy_duplication():
    cfg = DeliveryConfig(duplicate_rate=0.5, batch_size=20, straggler_rate=0.1, redeliver_batches=(1, 5, 9))
    r = run_demo(1500, 9, cfg)
    assert r.strategies[-1].diff.ok


def test_cli_demo(capsys):
    assert main(["--events", "1500", "demo"]) == 0
    assert "full pipeline" in capsys.readouterr().out


def test_cli_demo_json(capsys):
    assert main(["--events", "1500", "demo", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["rerun_same"] is True
    assert len(data["strategies"]) == 4


def test_cli_check(capsys):
    assert main(["--events", "1500", "check"]) == 0
    assert "passed" in capsys.readouterr().out


def test_cli_sql(capsys):
    assert main(["sql"]) == 0
    sql = capsys.readouterr().out
    for needle in (
        "CREATE OR REPLACE STREAM",
        "CREATE OR REPLACE TASK",
        "MERGE INTO",
        "QUALIFY ROW_NUMBER()",
        "s.lsn > t._lsn",
    ):
        assert needle in sql
