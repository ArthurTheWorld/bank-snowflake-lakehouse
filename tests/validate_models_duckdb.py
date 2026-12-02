#!/usr/bin/env python
"""
Valida a LÓGICA dos modelos dbt executando-os em DuckDB sobre os dados
reais do Berka (saída do ingestion/replay_events.py).

O que isto cobre:
  - contrato DDL <-> arquivos: as colunas do BRONZE são lidas do próprio
    infra/snowflake/02_ingestion.sql e aplicadas por POSIÇÃO, como o COPY faz
  - joins sem fan-out e totais batendo com a fonte (contagens e somas)
  - decodificação do birth_number reimplementada de forma independente em pandas
  - modelos incrementais: resultado incremental == resultado full-refresh,
    inclusive com um lote que chega FORA DE ORDEM (justifica o lookback) e
    com reentrega de um lote (dedupe)
  - todos os data tests do dbt (unique, not_null, relationships, ...)

O que NÃO cobre: sintaxe/semântica específica do Snowflake (TRY_TO_*, MERGE,
clustering, masking policies). Para isso é preciso uma conta real; aqui o dbt
roda numa CÓPIA do projeto com macros de compatibilidade DuckDB, filtro
incremental e masking policy trocados por equivalentes, e 'merge' trocado por
'delete+insert'.

Uso:
  python ingestion/replay_events.py --source-dir <asc> --local-dir /tmp/bank_out --batch-size 50000
  python tests/validate_models_duckdb.py --replay-dir /tmp/bank_out --source-dir <asc>
  # controle negativo (prova que o teste detecta o bug que o lookback evita):
  python tests/validate_models_duckdb.py ... --negative-control
Requer: dbt-core + dbt-duckdb, duckdb, pandas, pyyaml.
"""
from __future__ import annotations

import argparse
import gzip
import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "ingestion"))
import replay_events as rp  # noqa: E402

DBT_SRC = ROOT / "dbt_project"
DDL = ROOT / "infra" / "snowflake" / "02_ingestion.sql"
BASE_TS = pd.Timestamp("2026-01-01 00:00:00")

COMPAT_MACROS = [
    "create or replace macro try_to_timestamp_ntz(x, f) as try_strptime(x, '%Y%m%d %H:%M:%S')",
    "create or replace macro try_to_date(x, f) as cast(try_strptime(x, '%Y%m%d') as date)",
    "create or replace macro try_to_decimal(x, p, s) as try_cast(x as decimal(14, 2))",
    "create or replace macro try_to_number(x) as try_cast(x as bigint)",
]

DUCKDB_INCREMENTAL_FILTER = """{% macro incremental_loaded_filter(column='_loaded_at') %}
    {% if is_incremental() %}
    where {{ column }} > (
        select coalesce(max({{ column }}), timestamp '1900-01-01')
               - interval '{{ var("incremental_lookback_hours", 1) }} hour'
        from {{ this }}
    )
    {% endif %}
{% endmacro %}
"""
NOOP_MASKING = "{% macro apply_masking_policy(column, policy) %}select 1{% endmacro %}\n"


# ----------------------------------------------------------- DDL (contrato)
def bronze_columns() -> dict[str, list[str]]:
    """{TABELA: [colunas de dados, na ordem]} lido do 02_ingestion.sql."""
    sql = DDL.read_text()
    out = {}
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\);", sql, flags=re.S):
        cols = [line.split()[0] for line in body.splitlines() if line.strip() and not line.strip().startswith("--")]
        out[name.lower()] = [c.lower() for c in cols if not c.startswith("_")]
    return out


# ------------------------------------------------------------------ bronze
def read_files(replay_dir: Path, table: str, batch_filter):
    """[(nome_arquivo, numero_lote, df)] ; lote 0 = arquivo estático."""
    out = []
    for path in sorted((replay_dir / "bank" / table).glob("*.csv.gz")):
        m = re.search(r"_batch_(\d+)\.csv\.gz$", path.name)
        number = int(m.group(1)) if m else 0
        if batch_filter(number):
            out.append((path.name, number, pd.read_csv(io.BytesIO(gzip.open(path).read()), dtype=str, keep_default_na=False)))
    return out


def loaded_at_for(number: int) -> pd.Timestamp:
    # Cada lote "chega" 2h depois do anterior (maior que o lookback de 1h).
    return BASE_TS + pd.Timedelta(hours=2 * number)


def load_bronze(con, replay_dir: Path, batch_filter, loaded_at=loaded_at_for, include_static=True):
    cols = bronze_columns()
    con.execute("create schema if not exists bronze")
    tables = (rp.STATIC_TABLES if include_static else []) + [rp.STREAM_TABLE]
    for table in tables:
        for filename, number, df in read_files(replay_dir, table, batch_filter):
            if len(df.columns) != len(cols[table]):
                sys.exit(f"contrato quebrado: {table} tem {len(df.columns)} colunas no arquivo e {len(cols[table])} no DDL")
            df = df.copy()
            df.columns = cols[table]  # POSIÇÃO, como o COPY ($1, $2, ...)
            # Snowpipe grava campo vazio sem aspas como NULL; ' ' (espaço) continua ' '.
            df = df.replace({"": None}).astype("string")
            df["_file_name"] = filename
            df["_file_row_number"] = range(1, len(df) + 1)
            df["_loaded_at"] = loaded_at(number)
            exists = con.execute(
                "select count(*) from information_schema.tables where table_schema='bronze' and table_name=?", [table]
            ).fetchone()[0]
            con.register("df_in", df)
            con.execute(f"{'insert into bronze.' + table + ' select * from df_in' if exists else 'create table bronze.' + table + ' as select * from df_in'}")
            con.unregister("df_in")


# --------------------------------------------------------------- dbt copy
def make_workdir(tmp: Path, db_path: Path) -> Path:
    work = tmp / "dbt_project"
    shutil.copytree(DBT_SRC, work, ignore=shutil.ignore_patterns("target", "logs", "dbt_packages"))
    (work / "macros" / "incremental_filter.sql").write_text(DUCKDB_INCREMENTAL_FILTER)
    (work / "macros" / "apply_masking.sql").write_text(NOOP_MASKING)
    for sql in (work / "models").rglob("*.sql"):
        sql.write_text(sql.read_text().replace("incremental_strategy='merge'", "incremental_strategy='delete+insert'"))
    project = yaml.safe_load((work / "dbt_project.yml").read_text())
    project["on-run-start"] = COMPAT_MACROS
    (work / "dbt_project.yml").write_text(yaml.safe_dump(project, sort_keys=False))
    # memory_limit força o DuckDB a usar disco temporário em vez de abortar o
    # processo (SIGABRT) em máquinas com pouca RAM; ~1M de linhas com funções de
    # janela por conta x mês não cabem confortavelmente em 4 GB.
    profiles = {
        "bank": {
            "target": "dev",
            "outputs": {
                "dev": {
                    "type": "duckdb",
                    "path": str(db_path),
                    "threads": 2,
                    "settings": {"memory_limit": "1500MB", "preserve_insertion_order": False},
                }
            },
        }
    }
    (work / "profiles.yml").write_text(yaml.safe_dump(profiles))
    return work


def run_build(work: Path, label: str, *extra: str, retries: int = 2) -> None:
    env = {**os.environ, "DBT_PROFILES_DIR": str(work)}
    for attempt in range(retries + 1):
        r = subprocess.run(["dbt", "build", "--project-dir", str(work), *extra], env=env, capture_output=True, text=True)
        # returncode < 0 = processo morto por sinal (ex.: SIGABRT do DuckDB 1.1.3 em
        # máquina com pouca RAM; intermitente). Um build interrompido é seguro de
        # repetir: o DuckDB desfaz a transação incompleta. Erro de dbt (rc > 0) NÃO repete.
        if r.returncode >= 0 or attempt == retries:
            break
        print(f"[{label}] processo abortado (rc={r.returncode}); repetindo ({attempt + 1}/{retries})")
    lines = [l for l in r.stdout.splitlines() if "Done." in l or "WARN" in l or " ERROR" in l or "FAIL" in l]
    print(f"[{label}] exit={r.returncode}")
    for l in lines:
        print("   ", re.sub(r"\x1b\[[0-9;]*m", "", l).strip())
    if r.returncode != 0:
        cause = [l for l in (r.stdout + r.stderr).splitlines() if re.search(r"Error|abort|alloc|Out of Memory|Fatal|FATAL", l)]
        print("   causa provável:", *cause[:6], sep="\n     ")
        print(r.stdout[-2000:], r.stderr[:1500])
        sys.exit(f"dbt build falhou em: {label}")


# ------------------------------------------------------------------ checks
def snapshot(con) -> dict:
    one = lambda sql: con.execute(sql).fetchone()[0]
    return {
        "stg_transaction": one("select count(*) from SILVER.stg_transaction"),
        "fct_transactions": one("select count(*) from GOLD.fct_transactions"),
        "fct_signed_sum": float(one("select sum(signed_amount) from GOLD.fct_transactions")),
        "fct_balance_sum": float(one("select sum(balance_after) from GOLD.fct_transactions")),
        "dim_accounts": one("select count(*) from GOLD.dim_accounts"),
        "dim_clients": one("select count(*) from GOLD.dim_clients"),
        "dim_cards": one("select count(*) from GOLD.dim_cards"),
        "dim_districts": one("select count(*) from GOLD.dim_districts"),
        "fct_loans": one("select count(*) from GOLD.fct_loans"),
        "loan_amount_sum": float(one("select sum(loan_amount) from GOLD.fct_loans")),
        "agg_daily_rows": one("select count(*) from GOLD.agg_daily_flows"),
        "agg_daily_tx": one("select sum(transactions_count) from GOLD.agg_daily_flows"),
        "agg_monthly_rows": one("select count(*) from GOLD.agg_account_monthly"),
        "agg_monthly_net": float(one("select sum(net_flow) from GOLD.agg_account_monthly")),
    }


def expected_from_source(source_dir: Path) -> dict:
    t = rp.load_tables(source_dir)
    trans = t["transactions"].copy()
    trans["amount_f"] = trans["amount"].astype(float)
    trans["signed"] = trans["amount_f"].where(trans["type"] == "PRIJEM", -trans["amount_f"])
    months = trans["date"].str[:4]
    return {
        "transactions": len(trans),
        "signed_sum": float(trans["signed"].sum()),
        "accounts": len(t["account"]),
        "clients": len(t["client"]),
        "cards": len(t["card"]),
        "districts": len(t["district"]),
        "loans": len(t["loan"]),
        "loan_amount_sum": float(t["loan"]["amount"].astype(float).sum()),
        "days": trans["date"].nunique(),
        "account_months": len(set(zip(trans["account_id"], months))),
        "credit_rows": int((trans["type"] == "PRIJEM").sum()),
    }


def expected_clients(source_dir: Path) -> pd.DataFrame:
    """Decodifica birth_number de forma INDEPENDENTE dos modelos (em Python)."""
    c = rp.load_tables(source_dir)["client"]
    rows = []
    for cid, bn in zip(c["client_id"], c["birth_number"]):
        month = int(bn[2:4])
        sex = "F" if month > 50 else "M"
        month = month - 50 if month > 50 else month
        rows.append((int(cid), sex, pd.Timestamp(f"19{bn[:2]}-{month:02d}-{bn[4:6]}").date()))
    return pd.DataFrame(rows, columns=["client_id", "sex", "birth_date"]).sort_values("client_id").reset_index(drop=True)


def check(name: str, got, want, tol: float = 0.01) -> bool:
    ok = abs(float(got) - float(want)) <= tol
    print(f"  {'OK  ' if ok else 'ERRO'} {name}: modelo={got} fonte={want}")
    return ok


def run_scenario(replay_dir: Path, lookback_hours: int | None, label: str):
    """Fases 1-4; devolve (incremental, full, con_path_tmpdir_objects)."""
    t = tempfile.TemporaryDirectory()
    tmp = Path(t.name)
    db_path = tmp / "validate.duckdb"
    work = make_workdir(tmp, db_path)
    extra = ["--vars", f"{{incremental_lookback_hours: {lookback_hours}}}"] if lookback_hours is not None else []

    con = duckdb.connect(str(db_path))
    load_bronze(con, replay_dir, lambda n: n <= 8)  # cadastros + lotes 1..8
    con.close()
    run_build(work, f"{label} | fase 1: carga inicial (full)", *extra)

    con = duckdb.connect(str(db_path))
    load_bronze(con, replay_dir, lambda n: 9 <= n <= 15, include_static=False)
    con.close()
    run_build(work, f"{label} | fase 2: lotes 9-15 (incremental)", *extra)

    # Fase 2b: o lote 16 chega DEPOIS, mas com _loaded_at 30 min ANTES do lote 15
    # (transações confirmadas fora de ordem). Sem lookback ele seria ignorado.
    con = duckdb.connect(str(db_path))
    load_bronze(con, replay_dir, lambda n: n == 16, loaded_at=lambda n: loaded_at_for(15) - pd.Timedelta(minutes=30), include_static=False)
    con.close()
    run_build(work, f"{label} | fase 2b: lote 16 fora de ordem", *extra)

    con = duckdb.connect(str(db_path))
    load_bronze(con, replay_dir, lambda n: n >= 17, include_static=False)
    con.close()
    run_build(work, f"{label} | fase 3: lotes 17-22 (incremental)", *extra)

    # Fase 4: o lote 3 é reentregue (nome de arquivo diferente, mesmas linhas).
    con = duckdb.connect(str(db_path))
    load_bronze(con, replay_dir, lambda n: n == 3, loaded_at=lambda n: loaded_at_for(1000), include_static=False)
    con.close()
    run_build(work, f"{label} | fase 4: reentrega do lote 3 (dedupe)", *extra)

    con = duckdb.connect(str(db_path))
    incremental = snapshot(con)
    con.close()

    run_build(work, f"{label} | referência: full-refresh", "--full-refresh", *extra)
    con = duckdb.connect(str(db_path), read_only=True)
    full = snapshot(con)
    return incremental, full, con, t


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay-dir", required=True)
    parser.add_argument("--source-dir", required=True, help="pasta com os .asc originais")
    parser.add_argument("--negative-control", action="store_true", help="roda com lookback=0 e EXIGE divergência")
    args = parser.parse_args()
    replay_dir, source_dir = Path(args.replay_dir), Path(args.source_dir)

    if args.negative_control:
        incremental, full, con, t = run_scenario(replay_dir, 0, "controle (lookback=0)")
        con.close()
        t.cleanup()
        diffs = [k for k in full if incremental[k] != full[k] and not (isinstance(full[k], float) and abs(incremental[k] - full[k]) < 0.01)]
        print("\n== CONTROLE NEGATIVO (sem janela de segurança) ==")
        for k in diffs:
            print(f"  diverge {k}: incremental={incremental[k]} full={full[k]}")
        print("RESULTADO:", "o teste DETECTA a perda de dados sem lookback" if diffs else "PROBLEMA: o teste não detectou nada")
        sys.exit(0 if diffs else 1)

    incremental, full, con, t = run_scenario(replay_dir, None, "lookback=1h")
    want = expected_from_source(source_dir)

    # Checagens que precisam do banco aberto (modelos finais == full-refresh).
    got_clients = con.execute("select client_id, sex, birth_date from GOLD.dim_clients order by client_id").fetchdf()
    got_clients["birth_date"] = pd.to_datetime(got_clients["birth_date"]).dt.date
    exp_clients = expected_clients(source_dir)
    clients_ok = got_clients.reset_index(drop=True).equals(exp_clients)

    credit_rows = con.execute("select count(*) from GOLD.fct_transactions where direction = 'CREDIT'").fetchone()[0]
    loan_pay = con.execute("select count(*) from SILVER.stg_transaction where category = 'LOAN_PAYMENT'").fetchone()[0]
    interest = con.execute("select count(*) from SILVER.stg_transaction where category = 'INTEREST_CREDITED'").fetchone()[0]
    null_op = con.execute("select count(*) from SILVER.stg_transaction where operation_desc is null").fetchone()[0]
    owners = con.execute("select count(*) from GOLD.dim_accounts where owner_client_id is not null").fetchone()[0]
    ratios = con.execute(
        "select status_code, count(*) n, round(avg(repaid_ratio), 3) avg_ratio from GOLD.fct_loans group by 1 order by 1"
    ).fetchall()
    con.close()
    t.cleanup()

    src = rp.load_tables(source_dir)["transactions"]
    src_k = src["k_symbol"].str.strip()

    print("\n== incremental == full-refresh ==")
    all_ok = True
    for key in full:
        same = incremental[key] == full[key] or (isinstance(full[key], float) and abs(incremental[key] - full[key]) < 0.01)
        all_ok &= same
        print(f"  {'OK  ' if same else 'ERRO'} {key}: incremental={incremental[key]} full={full[key]}")

    print("\n== modelos vs fonte ==")
    all_ok &= check("fct_transactions linhas", full["fct_transactions"], want["transactions"])
    all_ok &= check("soma signed_amount", full["fct_signed_sum"], want["signed_sum"], 0.5)
    all_ok &= check("dim_accounts", full["dim_accounts"], want["accounts"])
    all_ok &= check("dim_clients", full["dim_clients"], want["clients"])
    all_ok &= check("dim_cards", full["dim_cards"], want["cards"])
    all_ok &= check("dim_districts", full["dim_districts"], want["districts"])
    all_ok &= check("fct_loans", full["fct_loans"], want["loans"])
    all_ok &= check("soma valor dos empréstimos", full["loan_amount_sum"], want["loan_amount_sum"])
    all_ok &= check("agg_daily_flows dias", full["agg_daily_rows"], want["days"])
    all_ok &= check("agg_daily_flows transações", full["agg_daily_tx"], want["transactions"])
    all_ok &= check("agg_account_monthly linhas (conta x mês)", full["agg_monthly_rows"], want["account_months"])
    all_ok &= check("direção CREDIT", credit_rows, want["credit_rows"])
    all_ok &= check("categoria LOAN_PAYMENT (UVER)", loan_pay, int((src_k == "UVER").sum()))
    all_ok &= check("categoria INTEREST_CREDITED (UROK)", interest, int((src_k == "UROK").sum()))
    all_ok &= check("operação nula (juros)", null_op, int((src["operation"].str.strip() == "").sum()))
    all_ok &= check("contas com titular", owners, want["accounts"])
    print(f"  {'OK  ' if clients_ok else 'ERRO'} birth_number decodificado == reimplementação independente em pandas ({len(exp_clients)} clientes)")
    all_ok &= clients_ok

    print("\n== sanidade de negócio: razão paga/devida por situação do empréstimo ==")
    for status, n, avg in ratios:
        print(f"  status {status}: {n:3d} empréstimos, razão média paga/devida = {avg}")

    print("\nRESULTADO:", "TUDO CONSISTENTE" if all_ok else "HÁ DIVERGÊNCIAS")
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
