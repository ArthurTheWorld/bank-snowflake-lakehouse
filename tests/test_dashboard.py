import datetime as dt
import re
from decimal import Decimal

import pandas as pd
import pytest
from sqlfluff.core import Linter

import backend as be
import logic
import queries
from dashboard_fixtures import CLIENTS, make_demo_db

HEX64 = "a" * 64


# ----------------------------------------------------------------- logic
@pytest.mark.parametrize("role,expected", [
    ("BANK_REPORTER", False), ("bank_reporter", False), ("BANK_LOADER", False),
    ("BANK_TRANSFORMER", True), ("SYSADMIN", True), ("accountadmin", True), ("SECURITYADMIN", True),
    ("", False), (None, False),
])
def test_privileged_roles(role, expected):
    assert logic.is_privileged_role(role) is expected


@pytest.mark.parametrize("bad", ["BANK_REPORTER; DROP DATABASE X", "A B", "1ABC", "", "ROLE'--", "R\nOLE"])
def test_validate_role_name_rejects_injection(bad):
    with pytest.raises(ValueError):
        logic.validate_role_name(bad)


def test_validate_role_name_normalizes_case():
    assert logic.validate_role_name("bank_reporter") == "BANK_REPORTER"


def frames(birth, partner):
    return pd.DataFrame({"birth_date": birth}), pd.DataFrame({"partner_account": partner})


def test_masking_detected_when_data_is_masked():
    s = logic.masking_status(*frames(["1970-01-01", "1945-01-01"], [HEX64, HEX64]))
    assert s == {"birth_date_masked": True, "partner_account_masked": True, "all_masked": True, "verifiable": True}


def test_masking_not_detected_on_real_data():
    s = logic.masking_status(*frames(["1970-12-13", "1945-01-01"], ["41403269", "12345678"]))
    assert s["birth_date_masked"] is False and s["partner_account_masked"] is False and not s["all_masked"]


def test_one_unmasked_row_breaks_the_guarantee():
    assert logic.masking_status(*frames(["1970-01-01", "1971-05-02"], [HEX64, HEX64]))["birth_date_masked"] is False
    assert logic.masking_status(*frames(["1970-01-01"], [HEX64, "41403269"]))["partner_account_masked"] is False


def test_hash_must_be_lowercase_sha256_hex():
    assert logic.masking_status(*frames(["1970-01-01"], ["A" * 64]))["partner_account_masked"] is False  # maiúsculas
    assert logic.masking_status(*frames(["1970-01-01"], ["a" * 63]))["partner_account_masked"] is False  # tamanho


def test_null_partner_accounts_are_ignored_but_all_null_is_unverifiable():
    assert logic.masking_status(*frames(["1970-01-01"], [HEX64, None]))["partner_account_masked"] is True
    s = logic.masking_status(*frames(["1970-01-01"], [None, None]))
    assert s["partner_account_masked"] is None and not s["verifiable"] and not s["all_masked"]


def test_empty_frames_are_never_reported_as_masked():
    s = logic.masking_status(pd.DataFrame({"birth_date": []}), pd.DataFrame({"partner_account": []}))
    assert s["birth_date_masked"] is None and not s["all_masked"] and not s["verifiable"]


def test_number_formatting_brazilian_style():
    assert logic.fmt_money(1234567.891) == "1.234.567,89"
    assert logic.fmt_int(1056320) == "1.056.320"


# --------------------------------------------------------------- queries
def test_render_coerces_parameters_to_int():
    assert "account_id = 576" in queries.render("account_monthly", account_id="576")
    with pytest.raises(ValueError):
        queries.render("account_monthly", account_id="1; drop table x")


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_every_query_parses_as_snowflake_sql(name):
    sql = queries.render(name, account_id=1) if "{account_id}" in queries.QUERIES[name] else queries.render(name)
    parsed = Linter(dialect="snowflake").parse_string(sql)
    assert not parsed.violations, [str(v) for v in parsed.violations]
    assert "unparsable" not in parsed.tree.descendant_type_set


def test_queries_only_touch_the_gold_schema():
    for sql in queries.QUERIES.values():
        sql = re.sub(r"extract\([^)]*\)", "", sql, flags=re.I)  # extract(year FROM col) não é tabela
        tables = re.findall(r"\b(?:from|join)\s+([\w.]+)", sql, flags=re.I)
        assert tables and all(t.upper().startswith("GOLD.") for t in tables), tables


# -------------------------------------------------------------- backends
@pytest.fixture
def duck(tmp_path):
    import duckdb

    con = duckdb.connect(str(make_demo_db(tmp_path)), read_only=True)
    return be.DuckDBBackend(con)


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_every_query_runs_on_the_demo_backend(duck, name):
    sql = queries.render(name, account_id=1) if "{account_id}" in queries.QUERIES[name] else queries.render(name)
    df = duck.query(sql)
    assert all(c == c.lower() for c in df.columns)
    assert len(df) > 0


def test_demo_backend_masks_for_analyst_and_not_for_privileged(duck):
    analyst = logic.masking_status(duck.query(queries.render("clients_sample")), duck.query(queries.render("partner_sample")))
    privileged = logic.masking_status(duck.query_privileged(queries.render("clients_sample")), duck.query_privileged(queries.render("partner_sample")))
    assert analyst["all_masked"] is True
    assert privileged["birth_date_masked"] is False and privileged["partner_account_masked"] is False


def test_mask_preserves_what_the_analysis_needs(duck):
    for name in ("age_distribution", "kpi_counts"):
        assert duck.query(queries.render(name)).equals(duck.query_privileged(queries.render(name)))
    # mesma conta externa => mesmo hash: a contagem por contraparte é preservada
    top = duck.query(queries.render("top_counterparties"))
    assert top["payments"].sum() > 0 and top["partner_account"].map(lambda v: len(v) == 64).all()


def test_demo_backend_role_and_count(duck):
    assert duck.current_role() == "BANK_REPORTER"
    assert duck.query(queries.render("kpi_counts")).iloc[0]["clients"] == CLIENTS


class FakeCursor:
    def __init__(self, log, fail_on=None):
        self.log, self.fail_on, self.description = log, fail_on, None

    def execute(self, sql):
        self.log.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("boom")
        self.description = [("COL_A",), ("COL_B",)]

    def fetchall(self):
        return [(1, "x")]

    def close(self):
        self.log.append("<close>")


class FakeConn:
    def __init__(self, fail_on=None):
        self.log, self.fail_on = [], fail_on

    def cursor(self):
        return FakeCursor(self.log, self.fail_on)


def test_snowflake_backend_lowercases_columns():
    df = be.SnowflakeBackend(FakeConn()).query("select 1")
    assert list(df.columns) == ["col_a", "col_b"]


def test_privileged_query_switches_role_and_always_restores_it():
    conn = FakeConn()
    be.SnowflakeBackend(conn, compare_role="BANK_TRANSFORMER").query_privileged("select 1")
    stmts = [s for s in conn.log if s != "<close>"]
    assert stmts == [
        "use role BANK_TRANSFORMER", "use warehouse TRANSFORM_WH", "select 1",
        "use role BANK_REPORTER", "use warehouse REPORTING_WH",
    ]


def test_role_is_restored_even_when_the_query_fails():
    conn = FakeConn(fail_on="select boom")
    backend = be.SnowflakeBackend(conn, compare_role="BANK_TRANSFORMER")
    with pytest.raises(RuntimeError):
        backend.query_privileged("select boom")
    assert conn.log[-2:] == ["use warehouse REPORTING_WH", "<close>"]
    assert "use role BANK_REPORTER" in conn.log


def test_compare_is_disabled_without_a_compare_role():
    backend = be.SnowflakeBackend(FakeConn())
    assert backend.supports_compare is False
    with pytest.raises(NotImplementedError):
        backend.query_privileged("select 1")


@pytest.mark.parametrize("kwargs", [{"compare_role": "X; drop"}, {"role": "A B"}, {"warehouse": "W'--"}])
def test_snowflake_backend_validates_identifiers(kwargs):
    with pytest.raises(ValueError):
        be.SnowflakeBackend(FakeConn(), **kwargs)


def test_get_backend_rejects_unknown_choice(monkeypatch):
    monkeypatch.setenv("DASHBOARD_BACKEND", "oracle")
    with pytest.raises(ValueError):
        be.get_backend()


def test_duckdb_backend_gives_a_helpful_error_when_db_is_missing(monkeypatch):
    monkeypatch.setenv("DASHBOARD_BACKEND", "duckdb")
    monkeypatch.setenv("DUCKDB_PATH", "/tmp/definitivamente_nao_existe.duckdb")
    with pytest.raises(FileNotFoundError, match="build_demo_db"):
        be.get_backend()


# ------------------------------------------- tipos do conector do Snowflake
def test_decimal_columns_become_float_and_other_types_are_untouched():
    rows = [(Decimal("1234.50"), dt.date(1993, 1, 1), 5, "a", None), (Decimal("99.10"), dt.date(1993, 2, 1), 7, "b", None)]
    df = be._to_frame(["LOAN_AMOUNT", "MONTH", "N", "TXT", "EMPTY"], rows)
    assert df["loan_amount"].dtype == "float64" and df.loc[0, "loan_amount"] == 1234.5
    assert df.loc[0, "loan_amount"] / 1e6 == pytest.approx(0.0012345)  # a conta que quebrava com Decimal
    assert isinstance(df.loc[0, "month"], dt.date) and df["n"].dtype == "int64" and df["txt"].tolist() == ["a", "b"]


def test_decimal_column_with_nulls_is_handled():
    df = be._to_frame(["V"], [(Decimal("1.5"),), (None,)])
    assert df["v"].dtype == "float64" and pd.isna(df.loc[1, "v"])
