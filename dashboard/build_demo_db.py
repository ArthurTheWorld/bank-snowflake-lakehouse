#!/usr/bin/env python
"""Gera o banco DuckDB de DEMONSTRAÇÃO do dashboard a partir do Berka real.

Reaproveita o pipeline do harness: replay -> bronze -> dbt (DuckDB) -> gold.
Depois monta, no arquivo final, só a camada GOLD:

  GOLD_RAW.*  dado SEM máscara (faz o papel da "visão privilegiada")
  GOLD.*      o que o analista vê. Tabelas sem dado pessoal são cópias; as duas
              com dado pessoal viram VIEWS que aplicam a MESMA lógica das masking
              policies de infra/snowflake/03_governance.sql:
                dim_clients.birth_date        -> DATE_TRUNC('YEAR', ...)   (MASK_BIRTH_DATE)
                fct_transactions.partner_account -> SHA-256 em hexadecimal  (MASK_ACCOUNT_REF)

ATENÇÃO: isto é uma EMULAÇÃO para demonstrar o dashboard sem conta Snowflake.
O mascaramento de verdade acontece no Snowflake, por papel.

Uso:
  python dashboard/build_demo_db.py --source-dir <pasta com os .asc> [--out demo/bank_demo.duckdb]
  python dashboard/build_demo_db.py --replay-dir /tmp/bank_out        # reaproveita um replay pronto
"""
from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "ingestion"))
import replay_events as rp  # noqa: E402
import validate_models_duckdb as vm  # noqa: E402

# tabela -> projeção mascarada (espelha o que as policies fazem para BANK_REPORTER)
MASKED = {
    "dim_clients": "* REPLACE (CAST(date_trunc('year', birth_date) AS DATE) AS birth_date)",
    "fct_transactions": "* REPLACE (CASE WHEN partner_account IS NULL THEN NULL ELSE sha256(partner_account) END AS partner_account)",
}


def build_gold_with_dbt(replay_dir: Path, workdir: Path) -> Path:
    db_path = workdir / "pipeline.duckdb"
    work = vm.make_workdir(workdir, db_path)
    con = duckdb.connect(str(db_path))
    vm.load_bronze(con, replay_dir, lambda n: True)
    con.close()
    vm.run_build(work, "demo: dbt build completo")
    return db_path


def assemble(pipeline_db: Path, out_path: Path) -> dict:
    if out_path.exists():
        out_path.unlink()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(out_path))
    con.execute(f"attach '{pipeline_db}' as src (read_only)")
    con.execute("create schema GOLD")
    con.execute("create schema GOLD_RAW")
    tables = [
        r[0]
        for r in con.execute(
            "select table_name from information_schema.tables "
            "where table_catalog = 'src' and upper(table_schema) = 'GOLD' order by 1"
        ).fetchall()
    ]
    counts = {}
    for table in tables:
        if table in MASKED:
            con.execute(f"create table GOLD_RAW.{table} as select * from src.GOLD.{table}")
            con.execute(f"create view GOLD.{table} as select {MASKED[table]} from GOLD_RAW.{table}")
        else:
            con.execute(f"create table GOLD.{table} as select * from src.GOLD.{table}")
            con.execute(f"create view GOLD_RAW.{table} as select * from GOLD.{table}")
        counts[table] = con.execute(f"select count(*) from GOLD.{table}").fetchone()[0]
    con.execute("detach src")
    con.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source-dir", help="pasta com os .asc do Berka (gera o replay em disco temporário)")
    parser.add_argument("--replay-dir", help="saída pronta de ingestion/replay_events.py")
    parser.add_argument("--out", default="demo/bank_demo.duckdb")
    args = parser.parse_args()
    if not args.source_dir and not args.replay_dir:
        parser.error("informe --source-dir ou --replay-dir")

    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t)
        replay_dir = Path(args.replay_dir) if args.replay_dir else tmp / "replay"
        if not args.replay_dir:
            rp.replay(
                rp.load_tables(Path(args.source_dir)),
                rp.LocalSink(replay_dir, "bank"),
                batch_size=50_000,
                log=lambda _: None,
            )
        pipeline_db = build_gold_with_dbt(replay_dir, tmp)
        counts = assemble(pipeline_db, Path(args.out))

    print(f"\nBanco de demonstração gerado em {args.out}")
    for table, n in counts.items():
        print(f"  GOLD.{table}: {n:,} linhas" + ("  (view mascarada)" if table in MASKED else ""))


if __name__ == "__main__":
    main()
