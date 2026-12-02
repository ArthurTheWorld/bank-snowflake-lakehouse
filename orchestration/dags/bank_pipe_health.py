"""Verificação de saúde dos Snowpipes (sem dependência de Airflow).

SYSTEM$PIPE_STATUS devolve um JSON como:
  {"executionState":"RUNNING","pendingFileCount":0,"lastIngestedTimestamp":"..."}
O Snowpipe falha em silêncio: um pipe pausado ou travado simplesmente para
de carregar e o dbt continua rodando sobre dado velho. Esta checagem
transforma esse silêncio em falha visível na DAG.
"""
from __future__ import annotations

import json
from typing import Iterable, List

PIPES = [
    "PIPE_DISTRICT",
    "PIPE_ACCOUNT",
    "PIPE_CLIENT",
    "PIPE_DISPOSITION",
    "PIPE_CARD",
    "PIPE_LOAN",
    "PIPE_STANDING_ORDER",
    "PIPE_TRANSACTIONS",
]


def evaluate_pipe_status(pipe: str, raw_status: str, max_pending_files: int = 500) -> List[str]:
    """Devolve a lista de problemas encontrados (vazia = saudável)."""
    try:
        status = json.loads(raw_status)
    except (TypeError, ValueError):
        return [f"{pipe}: resposta ilegível de SYSTEM$PIPE_STATUS: {raw_status!r}"]

    problems = []
    state = status.get("executionState")
    if state != "RUNNING":
        problems.append(f"{pipe}: executionState={state} (esperado RUNNING)")
    if status.get("error"):
        problems.append(f"{pipe}: erro reportado: {status['error']}")
    pending = status.get("pendingFileCount", 0)
    if pending is not None and pending > max_pending_files:
        problems.append(f"{pipe}: {pending} arquivos pendentes (limite {max_pending_files})")
    return problems


def check_pipes(fetch_status, pipes: Iterable[str] = PIPES, max_pending_files: int = 500) -> None:
    """fetch_status(pipe_name) -> str JSON. Levanta RuntimeError se houver problema."""
    problems: List[str] = []
    for pipe in pipes:
        problems += evaluate_pipe_status(pipe, fetch_status(pipe), max_pending_files)
    if problems:
        raise RuntimeError("Snowpipe com problema:\n  " + "\n  ".join(problems))
