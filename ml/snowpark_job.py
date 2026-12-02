"""Treino e escrita no Snowflake via Snowpark. A lógica está em risk_model (testada
localmente); aqui fica só a E/S.

NÃO foi executado numa conta Snowflake real (ver README): o teste usa uma sessão falsa.

Uso (papel BANK_TRANSFORMER, warehouse TRANSFORM_WH):
  export SNOWFLAKE_ACCOUNT=... SNOWFLAKE_USER=... SNOWFLAKE_PASSWORD=...
  python ml/snowpark_job.py
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone

import pandas as pd

import risk_model as rm

FEATURES_TABLE = "BANK_LAKEHOUSE.GOLD.ML_LOAN_FEATURES"
DB, SCHEMA = "BANK_LAKEHOUSE", "ML"


def build_session():  # pragma: no cover - precisa de conta real
    from snowflake.snowpark import Session

    return Session.builder.configs({
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "password": os.environ["SNOWFLAKE_PASSWORD"],
        "role": "BANK_TRANSFORMER",
        "warehouse": "TRANSFORM_WH",
        "database": DB,
        "schema": SCHEMA,
    }).create()


def run(session, n_boot: int = 1000) -> dict:
    df = session.table(FEATURES_TABLE).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    for col in df.columns:  # NUMBER vira Decimal/objeto no conector
        if df[col].dtype == object and col not in ("region",):
            df[col] = pd.to_numeric(df[col], errors="ignore")
    df["is_bad_loan"] = df["is_bad_loan"].astype(int)

    report = rm.evaluate(df, n_boot=n_boot)
    chosen = rm.best_model_name(report)
    scores = rm.score_table(df, report, chosen)

    cv = report["cv"]
    run_row = pd.DataFrame([{
        "RUN_TS": datetime.now(timezone.utc).replace(tzinfo=None),
        "MODEL_NAME": chosen,
        "N_LOANS": report["n_loans"],
        "N_BAD": report["n_bad"],
        "CV_AUC": cv[chosen]["auc"],
        "CV_AUC_LOW": cv[chosen]["auc_low"],
        "CV_AUC_HIGH": cv[chosen]["auc_high"],
        "BASELINE_TERMS_AUC": cv["logit_terms"]["auc"],
        "ADDS_SIGNAL": bool(cv[chosen].get("adds_signal_over_terms", False)),
        "DETAILS": json.dumps({k: v for k, v in report.items() if k not in ("oof",)}, default=float),
    }])
    session.write_pandas(run_row, "MODEL_RUNS", database=DB, schema=SCHEMA, overwrite=False)
    session.write_pandas(scores, "LOAN_RISK_SCORES", database=DB, schema=SCHEMA, overwrite=True)
    return {"model": chosen, "auc": cv[chosen]["auc"], "rows_scored": len(scores)}


if __name__ == "__main__":  # pragma: no cover
    print(run(build_session()))
