import json

import pytest

from bank_pipe_health import PIPES, check_pipes, evaluate_pipe_status


def status(**kw):
    base = {"executionState": "RUNNING", "pendingFileCount": 0}
    return json.dumps({**base, **kw})


def test_healthy_pipe_has_no_problems():
    assert evaluate_pipe_status("P", status()) == []


def test_paused_pipe_is_flagged():
    problems = evaluate_pipe_status("P", status(executionState="PAUSED"))
    assert len(problems) == 1 and "PAUSED" in problems[0]


def test_backlog_over_limit_is_flagged_but_at_limit_is_ok():
    assert evaluate_pipe_status("P", status(pendingFileCount=501), 500)
    assert evaluate_pipe_status("P", status(pendingFileCount=500), 500) == []


def test_reported_error_is_flagged():
    assert any("erro" in p for p in evaluate_pipe_status("P", status(error="boom")))


def test_unreadable_response_is_a_problem_not_a_crash():
    assert evaluate_pipe_status("P", "not json")
    assert evaluate_pipe_status("P", None)


def test_check_pipes_raises_listing_every_broken_pipe():
    def fetch(pipe):
        return status(executionState="STALLED") if pipe in ("PIPE_TRANSACTIONS", "PIPE_LOAN") else status()

    with pytest.raises(RuntimeError) as exc:
        check_pipes(fetch)
    message = str(exc.value)
    assert "PIPE_TRANSACTIONS" in message and "PIPE_LOAN" in message and "PIPE_CLIENT" not in message


def test_check_pipes_passes_when_all_healthy():
    check_pipes(lambda pipe: status())


def test_all_eight_pipes_are_monitored():
    assert len(PIPES) == 8
