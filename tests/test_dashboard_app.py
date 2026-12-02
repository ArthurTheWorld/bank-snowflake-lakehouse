"""Testa a INTERFACE (Streamlit AppTest) sobre um banco mínimo, inclusive a
trava de segurança: o dashboard não pode rodar com papel privilegiado nem
confiar apenas no papel declarado."""
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

import backend as be  # noqa: E402
from dashboard_fixtures import make_demo_db  # noqa: E402

APP = str(Path(__file__).parent.parent / "dashboard" / "app.py")


@pytest.fixture
def env(tmp_path, monkeypatch):
    import streamlit as st

    monkeypatch.setenv("DASHBOARD_BACKEND", "duckdb")
    monkeypatch.setenv("DUCKDB_PATH", str(make_demo_db(tmp_path)))
    monkeypatch.delenv("ALLOW_PRIVILEGED", raising=False)
    st.cache_resource.clear()
    st.cache_data.clear()
    yield monkeypatch
    st.cache_resource.clear()
    st.cache_data.clear()


def run():
    return AppTest.from_file(APP, default_timeout=60).run()


def test_app_renders_all_tabs_without_errors(env):
    at = run()
    assert not at.exception and not at.error
    assert [t.label for t in at.tabs] == ["Visão geral", "Contas", "Crédito", "Privacidade (LGPD)"]
    assert len(at.metric) == 5
    assert any("Mascaramento ativo" in s.value for s in at.success)


def test_account_selector_works(env):
    at = run()
    at.selectbox[0].set_value(2).run()
    assert not at.exception


def test_comparison_toggle_shows_warning_and_both_views(env):
    at = run()
    at = at.toggle[0].set_value(True).run()
    assert not at.exception
    assert any("nenhum dashboard deveria ter acesso privilegiado" in w.value for w in at.warning)


def test_app_refuses_to_run_with_a_privileged_role(env):
    env.setattr(be.DuckDBBackend, "current_role", lambda self: "BANK_TRANSFORMER")
    at = run()
    assert not at.exception
    assert any("BANK_TRANSFORMER" in e.value for e in at.error)
    assert len(at.tabs) == 0 and len(at.metric) == 0  # nada de dado foi mostrado


def test_privileged_role_can_be_allowed_explicitly(env):
    env.setattr(be.DuckDBBackend, "current_role", lambda self: "BANK_TRANSFORMER")
    env.setenv("ALLOW_PRIVILEGED", "1")
    assert len(run().tabs) == 4


def test_app_flags_unmasked_data_even_when_the_declared_role_is_fine(env):
    # papel declarado BANK_REPORTER, mas o dado chega SEM máscara (policy ausente/quebrada)
    env.setattr(be.DuckDBBackend, "query", be.DuckDBBackend.query_privileged)
    at = run()
    assert not at.exception
    assert any("SEM máscara" in e.value for e in at.error)
    assert not any("Mascaramento ativo" in s.value for s in at.success)


def test_app_shows_a_clear_error_when_the_backend_is_unavailable(env):
    env.setenv("DUCKDB_PATH", "/tmp/definitivamente_nao_existe.duckdb")
    at = run()
    assert not at.exception
    assert any("Não foi possível conectar" in e.value for e in at.error)


def test_app_works_with_the_types_the_snowflake_connector_returns(env):
    """O conector devolve NUMBER com casas decimais como decimal.Decimal (dtype object).
    Aqui o backend demo é forçado a entregar exatamente isso; o app inteiro tem de funcionar."""
    from decimal import Decimal

    real_run = be.DuckDBBackend._run

    def snowflake_like(self, sql):
        frame = real_run(self, sql)
        for col in frame.columns:
            if frame[col].dtype == "float64":
                frame[col] = frame[col].map(lambda v: None if v != v else Decimal(str(round(v, 2))))
        return be.normalize_frame(frame)

    env.setattr(be.DuckDBBackend, "_run", snowflake_like)
    at = run()
    assert not at.exception, [e.value for e in at.exception]
    assert len(at.tabs) == 4 and len(at.metric) == 5
