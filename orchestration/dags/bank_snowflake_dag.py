"""
DAG: saúde da ingestão -> frescor das fontes -> dbt build.

O Snowpipe carrega sozinho (event-driven); o Airflow NÃO dispara a carga.
Ele garante que a carga está saudável antes de transformar:

  check_pipes  ->  dbt_source_freshness  ->  dbt_build

Variáveis de ambiente esperadas no worker: SNOWFLAKE_ACCOUNT,
SNOWFLAKE_USER, SNOWFLAKE_PASSWORD (e DBT_PROJECT_DIR, DBT_TARGET).
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG

# Garante que o módulo irmão seja encontrado qualquer que seja o jeito de
# sincronizar/carregar as DAGs (pasta local, git bundle, DagBag avulso).
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

from bank_pipe_health import PIPES, check_pipes

DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt_project")
DBT_TARGET = os.getenv("DBT_TARGET", "dev")


def _check_snowpipes() -> None:
    import snowflake.connector  # import tardio: só o worker precisa do conector

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_LOADER_ROLE", "BANK_LOADER"),
        database="BANK_LAKEHOUSE",
        schema="BRONZE",
    )
    try:
        cursor = conn.cursor()

        def fetch(pipe: str) -> str:
            cursor.execute(f"select system$pipe_status('BANK_LAKEHOUSE.BRONZE.{pipe}')")
            return cursor.fetchone()[0]

        check_pipes(fetch, PIPES)
    finally:
        conn.close()


default_args = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="bank_snowflake_medallion",
    description="Valida Snowpipes, confere frescor do bronze e roda dbt (silver/gold) do banco Berka.",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,  # nunca duas execuções do dbt em paralelo sobre as mesmas tabelas
    default_args=default_args,
    tags=["snowflake", "dbt", "bank"],
) as dag:
    check_pipes_task = PythonOperator(task_id="check_snowpipes", python_callable=_check_snowpipes)

    source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"cd {DBT_DIR} && dbt source freshness --target {DBT_TARGET}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {DBT_DIR} && dbt build --target {DBT_TARGET}",
    )

    check_pipes_task >> source_freshness >> dbt_build
