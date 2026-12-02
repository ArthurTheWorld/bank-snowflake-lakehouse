"""Modelo de risco de calote de empréstimo (Berka): núcleo puro, sem Snowflake.

Decisões que importam (e que o README repete):
  * Só 682 empréstimos e ~11% maus (status B ou D): é um problema PEQUENO. O valor do
    projeto está no desenho sem vazamento e na avaliação honesta, não na acurácia.
  * O baseline que importa não é "chutar a taxa média" (AUC 0,5 por construção) e sim
    uma regressão logística só com as condições do empréstimo (valor, prazo, parcela).
    O modelo completo só "agrega sinal" se o intervalo da DIFERENÇA de AUC ficar
    acima de zero.
  * Avaliação: validação cruzada estratificada repetida (predições fora da amostra) +
    bootstrap dos 682 empréstimos para o intervalo de confiança.
  * Empréstimos C/D ainda estão em andamento: "mau" aqui significa B ou D até o fim dos
    dados, e C pode virar mau depois. É uma limitação do rótulo.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import RepeatedStratifiedKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

TARGET = "is_bad_loan"

# Condições do empréstimo: o que o banco sabe e define no ato da concessão.
TERMS = ["loan_amount", "duration_months", "monthly_payment"]

# Histórico da conta ANTES da concessão + contexto do distrito.
BEHAVIOUR = [
    "txn_count_prior", "history_months", "avg_balance_prior", "min_balance_prior",
    "last_balance_prior", "share_negative_balance_prior", "avg_monthly_credit_prior",
    "avg_monthly_debit_prior", "payment_to_income", "loan_to_avg_balance",
    "average_salary", "unemployment_rate_95", "crimes_96_per_1000",
]
FULL = TERMS + BEHAVIOUR

# Colunas que NUNCA podem entrar como feature: carregam o desfecho.
FORBIDDEN = {"repaid_ratio", "total_repaid", "status_code", "status_description", "is_running", TARGET}


def check_no_leakage(columns: list[str]) -> None:
    bad = FORBIDDEN & set(columns)
    if bad:
        raise ValueError(f"colunas com vazamento do desfecho: {sorted(bad)}")


def make_models(seed: int = 42) -> dict[str, Pipeline]:
    def logit(cols_note: str) -> Pipeline:  # noqa: ARG001 - só para legibilidade
        return Pipeline([
            ("imp", SimpleImputer(strategy="median", add_indicator=True)),
            ("sc", StandardScaler()),
            ("clf", LogisticRegression(C=0.5, class_weight="balanced", max_iter=2000, random_state=seed)),
        ])

    gbm = Pipeline([
        ("imp", SimpleImputer(strategy="median", add_indicator=True)),
        ("clf", GradientBoostingClassifier(
            n_estimators=150, max_depth=2, learning_rate=0.05, subsample=0.8, random_state=seed)),
    ])
    return {"logit_terms": logit("terms"), "logit_full": logit("full"), "gbm_full": gbm}


FEATURES_OF = {"logit_terms": TERMS, "logit_full": FULL, "gbm_full": FULL}


def _clone(model: Pipeline) -> Pipeline:
    from sklearn.base import clone
    return clone(model)


def oof_scores(model: Pipeline, X: pd.DataFrame, y: np.ndarray, n_splits: int = 5,
               n_repeats: int = 5, seed: int = 42) -> np.ndarray:
    """Probabilidade fora da amostra: cada linha só é pontuada por modelos que NÃO a viram.
    Média entre as repetições (cada repetição cobre todas as linhas exatamente uma vez)."""
    splitter = RepeatedStratifiedKFold(n_splits=n_splits, n_repeats=n_repeats, random_state=seed)
    total = np.zeros(len(y))
    for train, test in splitter.split(X, y):
        m = _clone(model).fit(X.iloc[train], y[train])
        total[test] += m.predict_proba(X.iloc[test])[:, 1]
    return total / n_repeats


def bootstrap_auc(y: np.ndarray, s_a: np.ndarray, s_b: np.ndarray | None = None,
                  n_boot: int = 1000, seed: int = 7) -> dict:
    """IC 95% do AUC de s_a (e da diferença s_a - s_b, mesmas reamostragens)."""
    rng = np.random.default_rng(seed)
    n = len(y)
    aucs, diffs = [], []
    for _ in range(n_boot):
        idx = rng.integers(0, n, n)
        yy = y[idx]
        if yy.min() == yy.max():
            continue
        a = roc_auc_score(yy, s_a[idx])
        aucs.append(a)
        if s_b is not None:
            diffs.append(a - roc_auc_score(yy, s_b[idx]))
    out = {
        "auc": float(roc_auc_score(y, s_a)),
        "auc_low": float(np.percentile(aucs, 2.5)),
        "auc_high": float(np.percentile(aucs, 97.5)),
    }
    if s_b is not None:
        out.update(delta=float(roc_auc_score(y, s_a) - roc_auc_score(y, s_b)),
                   delta_low=float(np.percentile(diffs, 2.5)), delta_high=float(np.percentile(diffs, 97.5)))
    return out


def capture_at_top(y: np.ndarray, score: np.ndarray, top: float = 0.2) -> float:
    """Fração dos maus que cai entre os `top` (20%) de maior risco. Sem modelo = `top`."""
    k = max(1, int(round(len(y) * top)))
    order = np.argsort(-score, kind="stable")[:k]
    return float(y[order].sum() / max(1, y.sum()))


def temporal_split(df: pd.DataFrame, test_fraction: float = 0.25) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Treina nos empréstimos mais antigos e testa nos mais novos (sem embaralhar)."""
    ordered = df.sort_values(["granted_on", "loan_id"]).reset_index(drop=True)
    cut = int(len(ordered) * (1 - test_fraction))
    return ordered.iloc[:cut], ordered.iloc[cut:]


def evaluate(df: pd.DataFrame, seed: int = 42, n_boot: int = 1000, n_repeats: int = 5) -> dict:
    """Avalia os três modelos. Devolve métricas, ICs e as predições fora da amostra."""
    check_no_leakage(FULL)
    if df[TARGET].nunique() < 2:
        raise ValueError("o alvo precisa ter as duas classes")
    y = df[TARGET].astype(int).to_numpy()
    models = make_models(seed)
    oof = {name: oof_scores(m, df[FEATURES_OF[name]], y, n_repeats=n_repeats, seed=seed)
           for name, m in models.items()}

    results = {}
    for name, score in oof.items():
        ref = None if name == "logit_terms" else oof["logit_terms"]
        r = bootstrap_auc(y, score, ref, n_boot=n_boot, seed=seed)
        r["pr_auc"] = float(average_precision_score(y, score))
        r["capture_top20"] = capture_at_top(y, score)
        r["adds_signal_over_terms"] = bool(ref is not None and r["delta_low"] > 0)
        results[name] = r

    train, test = temporal_split(df)
    temporal = {}
    for name, m in make_models(seed).items():
        ytr, yte = train[TARGET].astype(int).to_numpy(), test[TARGET].astype(int).to_numpy()
        if yte.min() == yte.max():
            temporal[name] = None
            continue
        fitted = m.fit(train[FEATURES_OF[name]], ytr)
        temporal[name] = float(roc_auc_score(yte, fitted.predict_proba(test[FEATURES_OF[name]])[:, 1]))

    return {
        "n_loans": int(len(y)), "n_bad": int(y.sum()), "bad_rate": float(y.mean()),
        "cv": results, "temporal_auc": temporal,
        "temporal_test_rows": int(len(test)), "temporal_test_bad": int(test[TARGET].sum()),
        "oof": oof,
    }


def best_model_name(report: dict) -> str:
    """Escolhe o de maior AUC fora da amostra; empate técnico favorece o mais simples."""
    cv = report["cv"]
    best = max(cv, key=lambda k: cv[k]["auc"])
    if cv[best].get("delta_low", 1) <= 0 and best != "logit_terms":
        return "logit_terms"
    return best


def fit_final(df: pd.DataFrame, name: str, seed: int = 42) -> Pipeline:
    y = df[TARGET].astype(int).to_numpy()
    return make_models(seed)[name].fit(df[FEATURES_OF[name]], y)


def score_table(df: pd.DataFrame, report: dict, model_name: str) -> pd.DataFrame:
    """Tabela de risco por empréstimo. O score dos empréstimos históricos é o FORA DA AMOSTRA
    (honesto); não usar predição do modelo final sobre as mesmas linhas em que ele treinou."""
    score = report["oof"][model_name]
    out = pd.DataFrame({
        "LOAN_ID": df["loan_id"].to_numpy(),
        "RISK_SCORE": np.round(score, 6),
        "MODEL_NAME": model_name,
        "SCORE_KIND": "out_of_fold",
    })
    out["RISK_BAND"] = pd.cut(out["RISK_SCORE"].rank(pct=True), [0, 0.5, 0.8, 1.0],
                              labels=["LOW", "MEDIUM", "HIGH"], include_lowest=True).astype(str)
    return out
