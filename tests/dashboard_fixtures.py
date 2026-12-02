"""Banco DuckDB mínimo no formato do GOLD, para testar o dashboard sem Snowflake.

Passa pelo MESMO caminho de produção do banco de demonstração
(build_demo_db.assemble), então o que é testado aqui é o mascaramento real
da demo, não uma cópia dele.
"""
from datetime import date
from pathlib import Path

import duckdb

import build_demo_db

CLIENTS = 30
HASHED_ACCOUNTS = ["41403269", "12345678", "87654321"]


def make_pipeline_db(path: Path) -> None:
    con = duckdb.connect(str(path))
    con.execute("create schema GOLD")
    con.execute("create table GOLD.dim_clients (client_id bigint, sex varchar, birth_date date, age_band varchar, district_id bigint, region varchar)")
    for i in range(1, CLIENTS + 1):
        # datas variadas e NUNCA em 1º de janeiro, para a máscara ser detectável
        con.execute("insert into GOLD.dim_clients values (?, ?, ?, ?, ?, ?)",
                    [i, "F" if i % 2 else "M", date(1940 + i, 2 + i % 10, 3 + i % 25), "35-44", 1 + i % 3, "Prague"])
    con.execute("create table GOLD.dim_accounts (account_id bigint, district_name varchar, region varchar, statement_frequency varchar)")
    con.execute("insert into GOLD.dim_accounts values (1, 'Hl.m. Praha', 'Prague', 'MONTHLY'), (2, 'Brno', 'south Moravia', 'WEEKLY')")
    con.execute("create table GOLD.agg_daily_flows (transacted_on date, transactions_count bigint, total_credits double, total_debits double, net_flow double)")
    con.execute("insert into GOLD.agg_daily_flows values ('1993-01-01', 10, 1000, 400, 600), ('1993-01-02', 5, 500, 700, -200), ('1993-02-01', 7, 900, 100, 800)")
    con.execute("create table GOLD.agg_account_monthly (account_id bigint, transacted_month date, transactions_count bigint, total_credits double, total_debits double, net_flow double, closing_balance double)")
    con.execute("insert into GOLD.agg_account_monthly values (1, '1993-01-01', 3, 100, 40, 60, 60), (1, '1993-02-01', 2, 50, 70, -20, 40)")
    con.execute("create table GOLD.fct_loans (loan_id bigint, loan_amount double, status_description varchar, repaid_ratio double)")
    con.execute("insert into GOLD.fct_loans values (1, 1000, 'FINISHED_OK', 1.0), (2, 2000, 'RUNNING_OK', 0.4), (3, 500, 'FINISHED_NOT_PAID', 0.7)")
    con.execute("create table GOLD.agg_loan_portfolio (region varchar, status_description varchar, loans_count bigint, total_amount double, avg_repaid_ratio double)")
    con.execute("insert into GOLD.agg_loan_portfolio values ('Prague', 'FINISHED_OK', 1, 1000, 1.0), ('Prague', 'RUNNING_OK', 1, 2000, 0.4)")
    con.execute("create table GOLD.fct_transactions (trans_id bigint, account_id bigint, transacted_on date, amount double, partner_bank varchar, partner_account varchar)")
    for i in range(60):
        partner = HASHED_ACCOUNTS[i % 3] if i % 4 else None
        con.execute("insert into GOLD.fct_transactions values (?, ?, ?, ?, ?, ?)",
                    [i + 1, 1 + i % 2, date(1993, 1, 1 + i % 28), 10.0 + i, "AB" if partner else None, partner])
    con.close()


def make_demo_db(tmp_path: Path) -> Path:
    pipeline = tmp_path / "pipeline.duckdb"
    out = tmp_path / "demo.duckdb"
    make_pipeline_db(pipeline)
    build_demo_db.assemble(pipeline, out)
    return out
