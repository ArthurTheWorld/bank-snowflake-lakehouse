"""Acesso a dados do dashboard: Snowflake (real) ou DuckDB (demo local).

Todas as consultas devolvem DataFrames com colunas em minúsculas, para que a
interface não dependa de qual backend está ativo.
"""
from __future__ import annotations

import os
import re
from abc import ABC, abstractmethod
from decimal import Decimal
from typing import Optional

import pandas as pd

from logic import EXPECTED_ROLE, validate_role_name


class Backend(ABC):
    name: str
    supports_compare: bool = False

    @abstractmethod
    def query(self, sql: str) -> pd.DataFrame:
        """Executa como o papel de CONSUMO (o que o analista enxerga)."""

    @abstractmethod
    def current_role(self) -> str: ...

    def query_privileged(self, sql: str) -> pd.DataFrame:
        raise NotImplementedError("comparação privilegiada não está habilitada")

    def describe(self) -> str:
        return self.name


def normalize_frame(frame: pd.DataFrame) -> pd.DataFrame:
    """O conector do Snowflake devolve NUMBER com casas decimais como decimal.Decimal
    (coluna dtype=object). A interface faz contas e gráficos com float, e
    `Decimal / float` levanta TypeError. Colunas com Decimal viram float; o resto
    (int, date, texto) fica como está."""
    for column in frame.columns:
        series = frame[column]
        if series.dtype == object and series.map(lambda v: isinstance(v, Decimal)).any():
            frame[column] = pd.to_numeric(series.map(lambda v: float(v) if isinstance(v, Decimal) else v))
    return frame


def _to_frame(columns, rows) -> pd.DataFrame:
    return normalize_frame(pd.DataFrame(rows, columns=[str(c).lower() for c in columns]))


class SnowflakeBackend(Backend):
    name = "Snowflake"

    def __init__(
        self,
        conn,
        role: str = EXPECTED_ROLE,
        warehouse: str = "REPORTING_WH",
        compare_role: Optional[str] = None,
        compare_warehouse: str = "TRANSFORM_WH",
    ):
        self._conn = conn
        self.role = validate_role_name(role)
        self.warehouse = validate_role_name(warehouse)
        self.compare_role = validate_role_name(compare_role) if compare_role else None
        self.compare_warehouse = validate_role_name(compare_warehouse)
        self.supports_compare = self.compare_role is not None

    @classmethod
    def from_env(cls) -> "SnowflakeBackend":
        import snowflake.connector  # import tardio: o modo demo não precisa do conector

        role = os.getenv("SNOWFLAKE_ROLE", EXPECTED_ROLE)
        warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "REPORTING_WH")
        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            role=role,
            warehouse=warehouse,
            database="BANK_LAKEHOUSE",
            schema="GOLD",
        )
        return cls(
            conn,
            role=role,
            warehouse=warehouse,
            compare_role=os.getenv("DASHBOARD_COMPARE_ROLE") or None,
            compare_warehouse=os.getenv("DASHBOARD_COMPARE_WAREHOUSE", "TRANSFORM_WH"),
        )

    def _run(self, sql: str) -> pd.DataFrame:
        cursor = self._conn.cursor()
        try:
            cursor.execute(sql)
            return _to_frame([d[0] for d in cursor.description], cursor.fetchall())
        finally:
            cursor.close()

    def query(self, sql: str) -> pd.DataFrame:
        return self._run(sql)

    def current_role(self) -> str:
        return str(self._run("select current_role()").iloc[0, 0])

    def query_privileged(self, sql: str) -> pd.DataFrame:
        """SOMENTE demonstração: roda a mesma consulta com outro papel (o
        usuário precisa ter os dois papéis). O papel de consumo é SEMPRE
        restaurado, mesmo se a consulta falhar."""
        if not self.compare_role:
            raise NotImplementedError("defina DASHBOARD_COMPARE_ROLE para habilitar a comparação")
        cursor = self._conn.cursor()
        try:
            cursor.execute(f"use role {self.compare_role}")
            cursor.execute(f"use warehouse {self.compare_warehouse}")
            cursor.execute(sql)
            return _to_frame([d[0] for d in cursor.description], cursor.fetchall())
        finally:
            try:
                cursor.execute(f"use role {self.role}")
                cursor.execute(f"use warehouse {self.warehouse}")
            finally:
                cursor.close()


class DuckDBBackend(Backend):
    """Demo local. O schema GOLD tem VIEWS que aplicam a mesma lógica das
    masking policies (ver dashboard/build_demo_db.py); GOLD_RAW tem o dado sem
    máscara, que faz o papel da "visão privilegiada"."""

    name = "DuckDB (demo local)"
    supports_compare = True

    def __init__(self, con):
        self._con = con

    @classmethod
    def from_env(cls) -> "DuckDBBackend":
        import duckdb

        path = os.getenv("DUCKDB_PATH", "demo/bank_demo.duckdb")
        if not os.path.exists(path):
            raise FileNotFoundError(
                f"{path} não existe. Gere o banco de demonstração com: "
                "python dashboard/build_demo_db.py --source-dir <pasta com os .asc do Berka>"
            )
        return cls(duckdb.connect(path, read_only=True))

    def _run(self, sql: str) -> pd.DataFrame:
        cursor = self._con.cursor()  # um cursor por consulta: o Streamlit usa várias threads
        try:
            frame = cursor.execute(sql).fetchdf()
        finally:
            cursor.close()
        frame.columns = [c.lower() for c in frame.columns]
        return frame

    def query(self, sql: str) -> pd.DataFrame:
        return self._run(sql)

    def current_role(self) -> str:
        return EXPECTED_ROLE

    def query_privileged(self, sql: str) -> pd.DataFrame:
        return self._run(re.sub(r"\bGOLD\.", "GOLD_RAW.", sql))

    def describe(self) -> str:
        return f"{self.name} — mascaramento emulado por views"


def get_backend() -> Backend:
    choice = os.getenv("DASHBOARD_BACKEND", "snowflake").lower()
    if choice == "duckdb":
        return DuckDBBackend.from_env()
    if choice == "snowflake":
        return SnowflakeBackend.from_env()
    raise ValueError(f"DASHBOARD_BACKEND inválido: {choice!r} (use 'snowflake' ou 'duckdb')")
