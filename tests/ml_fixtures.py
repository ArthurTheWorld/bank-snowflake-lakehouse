"""Dados sintéticos com o formato do Gold do Berka, para testar o ML sem os dados reais.

O sinal é PLANTADO de propósito: o risco de calote sobe com payment_to_income e com o
saldo negativo ANTES da concessão. Assim dá para provar que o pipeline o encontra
(controle positivo) e que não inventa sinal quando o rótulo é aleatório (controle negativo).
"""
from __future__ import annotations

import re
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
FEATURES_SQL = ROOT / "dbt_project" / "models" / "marts" / "ml_loan_features.sql"


def make_gold(n_loans: int = 682, seed: int = 3, signal: bool = True) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    districts = pd.DataFrame({
        "district_id": range(1, 11), "average_salary": rng.integers(8000, 12000, 10),
        "unemployment_rate_95": rng.uniform(1, 9, 10).round(2),
        "crimes_96_per_1000": rng.uniform(5, 40, 10).round(2),
    })
    loans, txns = [], []
    trans_id = 1
    for i in range(n_loans):
        account = 1000 + i
        granted = pd.Timestamp("1993-07-01") + pd.Timedelta(days=int(rng.integers(0, 1600)))
        income = float(rng.uniform(6000, 20000))
        amount = float(rng.uniform(20000, 400000))
        months = int(rng.choice([12, 24, 36, 48, 60]))
        payment = round(amount / months, 2)
        stress = payment / income                       # sobe com parcela / renda
        balance = float(rng.uniform(2000, 30000))
        history = int(rng.integers(3, 30))
        neg_months = 0
        start = granted - pd.DateOffset(months=history)
        for m in range(history + 8):                    # 8 meses DEPOIS da concessão
            day = start + pd.DateOffset(months=m)
            credit = income * rng.uniform(0.8, 1.2)
            debit = income * rng.uniform(0.7, 1.4 if stress > 0.35 else 1.1)
            for amt, direction in ((credit, "CREDIT"), (debit, "DEBIT")):
                balance += amt if direction == "CREDIT" else -amt
                if balance < 0 and day < granted:
                    neg_months += 1
                txns.append((trans_id, account, day.date(), direction, round(amt, 2), round(balance, 2)))
                trans_id += 1
        if signal:
            p = 1 / (1 + np.exp(-(-3.2 + 5.5 * (stress - 0.25) + 0.12 * neg_months)))
        else:
            p = 0.11
        bad = bool(rng.random() < p)
        loans.append((i + 1, account, int(rng.integers(1, 11)), granted.date(), amount, months, payment, bad))
    return {
        "dim_districts": districts,
        "fct_loans": pd.DataFrame(loans, columns=[
            "loan_id", "account_id", "district_id", "granted_on", "loan_amount", "duration_months",
            "monthly_payment", "is_bad_loan"]).assign(region="X"),
        "fct_transactions": pd.DataFrame(txns, columns=[
            "trans_id", "account_id", "transacted_on", "direction", "amount", "balance_after"]),
    }


def render_model(sql: str) -> str:
    return re.sub(r"\{\{\s*ref\('(\w+)'\)\s*\}\}", r"\1", sql)


def build_features(gold: dict[str, pd.DataFrame]) -> pd.DataFrame:
    con = duckdb.connect()
    for name, frame in gold.items():
        con.register(name, frame)
        con.execute(f"create table {name}_t as select * from {name}")
        con.execute(f"drop view {name}")
        con.execute(f"alter table {name}_t rename to {name}")
    sql = render_model(FEATURES_SQL.read_text())
    out = con.execute(sql).df()
    con.close()
    return out
