"""Cria ou derruba um clone zero-copy do banco BANK_LAKEHOUSE para o CI.

O clone não copia dados (só metadados), então é instantâneo e quase sem
custo de armazenamento. O dbt roda contra o clone (target 'ci') e o clone é
descartado no fim, sem nunca tocar o banco de verdade.

Trava de segurança: só aceita nomes que comecem com BANK_LAKEHOUSE_CI_.
Assim um erro de variável não consegue clonar por cima nem derrubar o
BANK_LAKEHOUSE real.

Uso:  python ci/snowflake_clone.py create|drop <NOME_DO_CLONE>
Env:  SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, DBT_CI_ROLE (opcional)
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from typing import List

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "orchestration" / "dags"))
from bank_pipe_health import PIPES  # noqa: E402

SOURCE_DB = "BANK_LAKEHOUSE"
CLONE_PREFIX = "BANK_LAKEHOUSE_CI_"


def validate_clone_name(name: str) -> str:
    if not re.fullmatch(r"[A-Z0-9_]+", name):
        raise ValueError(f"nome de clone inválido: {name!r} (use A-Z, 0-9 e _)")
    if not name.startswith(CLONE_PREFIX):
        raise ValueError(f"o clone deve começar com {CLONE_PREFIX}; recebido {name!r}")
    return name


def statements(action: str, clone_db: str) -> List[str]:
    clone_db = validate_clone_name(clone_db)
    if action == "create":
        stmts = [f"CREATE OR REPLACE DATABASE {clone_db} CLONE {SOURCE_DB}"]
        # Defensivo: um clone não deve ingerir dados por conta própria.
        stmts += [
            f"ALTER PIPE {clone_db}.BRONZE.{pipe} SET PIPE_EXECUTION_PAUSED = TRUE" for pipe in PIPES
        ]
        return stmts
    if action == "drop":
        return [f"DROP DATABASE IF EXISTS {clone_db}"]
    raise ValueError(f"ação desconhecida: {action!r}")


def main(argv: List[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    action, clone_db = argv[1], argv[2]
    stmts = statements(action, clone_db)

    import snowflake.connector  # import tardio: os testes não precisam do conector

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("DBT_CI_ROLE", "SYSADMIN"),
    )
    try:
        cursor = conn.cursor()
        for stmt in stmts:
            print(f"> {stmt}")
            cursor.execute(stmt)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
