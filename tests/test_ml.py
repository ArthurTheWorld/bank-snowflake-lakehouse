"""Testes do modelo de risco: SQL de features, núcleo ML e a E/S do Snowpark (sessão falsa)."""
import json

import numpy as np
import pandas as pd
import pytest

import risk_model as rm
import snowpark_job as job
from ml_fixtures import build_features, make_gold


@pytest.fixture(scope="module")
def gold():
    return make_gold()


@pytest.fixture(scope="module")
def features(gold):
    return build_features(gold)


# ------------------------------------------------------------------ SQL de features
def test_uma_linha_por_emprestimo(gold, features):
    assert len(features) == len(gold["fct_loans"])
    assert features["loan_id"].is_unique


def test_features_batem_com_calculo_independente(gold, features):
    """Recalcula em pandas, de forma independente, as features de alguns empréstimos."""
    loans, tx = gold["fct_loans"], gold["fct_transactions"]
    for loan_id in (1, 50, 300, 682):
        loan = loans[loans.loan_id == loan_id].iloc[0]
        prior = tx[(tx.account_id == loan.account_id) & (tx.transacted_on < loan.granted_on)]
        row = features[features.loan_id == loan_id].iloc[0]
        assert row.txn_count_prior == len(prior)
        assert row.avg_balance_prior == pytest.approx(prior.balance_after.mean(), rel=1e-9)
        assert row.min_balance_prior == pytest.approx(prior.balance_after.min())
        last = prior.sort_values(["transacted_on", "trans_id"]).iloc[-1]
        assert row.last_balance_prior == pytest.approx(last.balance_after)
        assert row.share_negative_balance_prior == pytest.approx((prior.balance_after < 0).mean())


def test_sem_vazamento_do_futuro(gold, features):
    """Altera as transações POSTERIORES à concessão: nenhuma feature pode mudar."""
    tampered = {k: v.copy() for k, v in gold.items()}
    tx = tampered["fct_transactions"]
    granted = tampered["fct_loans"].set_index("account_id")["granted_on"]
    after = tx["transacted_on"] >= tx["account_id"].map(granted)
    tx.loc[after, "amount"] *= 100
    tx.loc[after, "balance_after"] = -999999.0
    changed = build_features(tampered).set_index("loan_id").sort_index()
    base = features.set_index("loan_id").sort_index()
    pd.testing.assert_frame_equal(base.drop(columns=["granted_on"]), changed.drop(columns=["granted_on"]))


def test_sem_colunas_do_desfecho(features):
    assert not rm.FORBIDDEN.intersection(set(features.columns) - {rm.TARGET})
    rm.check_no_leakage(rm.FULL)


def test_check_no_leakage_barra_repaid_ratio():
    with pytest.raises(ValueError, match="repaid_ratio"):
        rm.check_no_leakage(rm.FULL + ["repaid_ratio"])


# ------------------------------------------------------------------ núcleo ML
@pytest.fixture(scope="module")
def report(features):
    return rm.evaluate(features, n_boot=300, n_repeats=3)


def test_controle_positivo_acha_o_sinal_plantado(report):
    full = report["cv"]["logit_full"]
    assert full["auc_low"] > 0.6
    assert full["adds_signal_over_terms"] is True
    assert report["cv"]["logit_full"]["capture_top20"] > 0.3   # sem modelo seria 0,2


def test_controle_negativo_nao_inventa_sinal():
    feats = build_features(make_gold(seed=11, signal=False))
    rep = rm.evaluate(feats, n_boot=300, n_repeats=3)
    for name, r in rep["cv"].items():
        assert r["auc_low"] < 0.5 < r["auc_high"] + 0.05, (name, r)
        assert not r["adds_signal_over_terms"], name


def test_rotulo_embaralhado_derruba_o_auc(features):
    shuffled = features.copy()
    shuffled[rm.TARGET] = np.random.default_rng(0).permutation(shuffled[rm.TARGET].to_numpy())
    rep = rm.evaluate(shuffled, n_boot=200, n_repeats=2)
    assert rep["cv"]["gbm_full"]["auc"] < 0.62


def test_predicoes_sao_fora_da_amostra(features):
    """Um modelo que decora (sobreajuste total) seria perfeito na amostra; fora dela não."""
    y = features[rm.TARGET].astype(int).to_numpy()
    model = rm.make_models()["gbm_full"]
    in_sample = model.fit(features[rm.FULL], y).predict_proba(features[rm.FULL])[:, 1]
    oof = rm.oof_scores(rm.make_models()["gbm_full"], features[rm.FULL], y, n_repeats=2)
    from sklearn.metrics import roc_auc_score
    assert roc_auc_score(y, in_sample) > roc_auc_score(y, oof) + 0.02


def test_split_temporal_nao_mistura_epocas(features):
    train, test = rm.temporal_split(features)
    assert train["granted_on"].max() <= test["granted_on"].min()
    assert len(train) + len(test) == len(features)
    assert set(train["loan_id"]).isdisjoint(test["loan_id"])


def test_deterministico(features):
    a = rm.evaluate(features, n_boot=50, n_repeats=2)
    b = rm.evaluate(features, n_boot=50, n_repeats=2)
    np.testing.assert_allclose(a["oof"]["gbm_full"], b["oof"]["gbm_full"])


def test_exige_as_duas_classes(features):
    one = features.copy()
    one[rm.TARGET] = False
    with pytest.raises(ValueError, match="duas classes"):
        rm.evaluate(one)


def test_escolha_prefere_o_simples_em_empate(report):
    fake = {"cv": {
        "logit_terms": {"auc": 0.70},
        "logit_full": {"auc": 0.71, "delta_low": -0.02},
        "gbm_full": {"auc": 0.72, "delta_low": -0.01},
    }}
    assert rm.best_model_name(fake) == "logit_terms"


def test_tabela_de_scores(features, report):
    chosen = rm.best_model_name(report)
    table = rm.score_table(features, report, chosen)
    assert list(table.columns) == ["LOAN_ID", "RISK_SCORE", "MODEL_NAME", "SCORE_KIND", "RISK_BAND"]
    assert len(table) == len(features) and table["LOAN_ID"].is_unique
    assert set(table["SCORE_KIND"]) == {"out_of_fold"}
    assert set(table["RISK_BAND"]) <= {"LOW", "MEDIUM", "HIGH"}
    assert table["RISK_SCORE"].between(0, 1).all()


# ------------------------------------------------------------------ Snowpark (sessão falsa)
class FakeSession:
    def __init__(self, frame):
        self.frame, self.writes = frame, []

    def table(self, name):
        assert name == job.FEATURES_TABLE
        up = self.frame.copy()
        up.columns = [c.upper() for c in up.columns]
        return type("T", (), {"to_pandas": lambda _self: up})()

    def write_pandas(self, df, table, **kw):
        self.writes.append((table, df.copy(), kw))


def test_job_escreve_runs_e_scores(features):
    s = FakeSession(features)
    out = job.run(s, n_boot=100)
    tables = {t: (df, kw) for t, df, kw in s.writes}
    assert set(tables) == {"MODEL_RUNS", "LOAN_RISK_SCORES"}
    runs, runs_kw = tables["MODEL_RUNS"]
    scores, scores_kw = tables["LOAN_RISK_SCORES"]
    assert len(runs) == 1 and runs["N_LOANS"].iloc[0] == len(features)
    assert runs["CV_AUC"].iloc[0] == pytest.approx(out["auc"])
    assert json.loads(runs["DETAILS"].iloc[0])["n_loans"] == len(features)
    assert runs_kw["overwrite"] is False        # histórico de execuções só cresce
    assert scores_kw["overwrite"] is True       # scores refletem sempre o último treino
    assert scores["LOAN_ID"].is_unique and len(scores) == len(features)
    assert out["rows_scored"] == len(features)


def test_train_local_gera_relatorio(tmp_path, features):
    import duckdb
    import train_local

    db = tmp_path / "demo.duckdb"
    con = duckdb.connect(str(db))
    con.execute("create schema GOLD_RAW")
    con.register("f", features)
    con.execute("create table GOLD_RAW.ml_loan_features as select * from f")
    con.close()
    out = tmp_path / "r.md"
    import sys
    argv, sys.argv = sys.argv, ["train_local", "--duckdb", str(db), "--out", str(out), "--boot", "100"]
    try:
        train_local.main()
    finally:
        sys.argv = argv
    text = out.read_text(encoding="utf-8")
    assert "logit_terms" in text and "gbm_full" in text and "fora da amostra" in text
    assert "Modelo escolhido" in text
