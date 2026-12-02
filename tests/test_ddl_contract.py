"""Contrato entre os arquivos do replay, as tabelas BRONZE e os pipes.

O COPY do Snowpipe lê por POSIÇÃO ($1, $2, ...). Se alguém adicionar uma
coluna na tabela e esquecer o pipe (ou o contrário), os dados entram
deslocados sem erro. Estes testes pegam isso no CI, sem conta Snowflake.
"""
import re
from pathlib import Path

import pytest

import replay_events as rp

DDL = (Path(__file__).parent.parent / "infra" / "snowflake" / "02_ingestion.sql").read_text()

# Número de colunas de cada arquivo original do Berka (documentação do dataset).
SOURCE_COLUMNS = {
    "district": 16, "account": 4, "client": 3, "disposition": 4,
    "card": 4, "loan": 7, "standing_order": 6, "transactions": 10,
}


def tables():
    out = {}
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\);", DDL, flags=re.S):
        cols = [l.split()[0] for l in body.splitlines() if l.strip() and not l.strip().startswith("--")]
        out[name.lower()] = cols
    return out


def pipes():
    out = {}
    for name, select in re.findall(r"CREATE PIPE IF NOT EXISTS PIPE_(\w+) AUTO_INGEST = TRUE AS\s+COPY INTO \w+ FROM \(\s+SELECT\s+(.*?)\s+FROM", DDL, flags=re.S):
        out[name.lower()] = select
    return out


def test_every_replay_table_has_a_bronze_table_and_a_pipe():
    assert set(tables()) == set(rp.SOURCE_FILES) == set(pipes()) == set(SOURCE_COLUMNS)


@pytest.mark.parametrize("table", sorted(SOURCE_COLUMNS))
def test_table_has_expected_data_columns_plus_three_metadata_columns(table):
    cols = tables()[table]
    data = [c for c in cols if not c.startswith("_")]
    meta = [c for c in cols if c.startswith("_")]
    assert len(data) == SOURCE_COLUMNS[table]
    assert meta == ["_FILE_NAME", "_FILE_ROW_NUMBER", "_LOADED_AT"]


@pytest.mark.parametrize("table", sorted(SOURCE_COLUMNS))
def test_pipe_selects_exactly_the_positions_of_the_data_columns(table):
    positions = [int(n) for n in re.findall(r"\$(\d+)", pipes()[table])]
    assert positions == list(range(1, SOURCE_COLUMNS[table] + 1))
    assert "METADATA$FILENAME" in pipes()[table]


@pytest.mark.parametrize("table", sorted(SOURCE_COLUMNS))
def test_pipe_reads_the_prefix_the_replay_writes(table):
    assert f"@BANK_STAGE/{table}/" in DDL


def test_pipe_health_monitors_exactly_these_pipes():
    from bank_pipe_health import PIPES

    assert sorted(PIPES) == sorted(f"PIPE_{t.upper()}" for t in SOURCE_COLUMNS)
