import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ci"))
import snowflake_clone as sc  # noqa: E402


def test_create_clones_source_and_pauses_every_pipe():
    stmts = sc.statements("create", "BANK_LAKEHOUSE_CI_123")
    assert stmts[0] == "CREATE OR REPLACE DATABASE BANK_LAKEHOUSE_CI_123 CLONE BANK_LAKEHOUSE"
    assert len([s for s in stmts if s.startswith("ALTER PIPE")]) == 8
    assert all("PIPE_EXECUTION_PAUSED = TRUE" in s for s in stmts[1:])


def test_drop_only_targets_the_clone():
    assert sc.statements("drop", "BANK_LAKEHOUSE_CI_123") == ["DROP DATABASE IF EXISTS BANK_LAKEHOUSE_CI_123"]


@pytest.mark.parametrize("name", ["BANK_LAKEHOUSE", "BANK_LAKEHOUSE_CI", "PROD", "bank_lakehouse_ci_1"])
def test_refuses_to_touch_the_real_database_or_unprefixed_names(name):
    for action in ("create", "drop"):
        with pytest.raises(ValueError):
            sc.statements(action, name)


@pytest.mark.parametrize("name", ["BANK_LAKEHOUSE_CI_1; DROP DATABASE X", "BANK_LAKEHOUSE_CI_1 --"])
def test_rejects_injection_attempts(name):
    with pytest.raises(ValueError):
        sc.statements("drop", name)


def test_unknown_action():
    with pytest.raises(ValueError):
        sc.statements("truncate", "BANK_LAKEHOUSE_CI_1")
