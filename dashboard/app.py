"""
Dashboard do Bank Lakehouse — visão do ANALISTA (papel BANK_REPORTER).

Lê só a camada GOLD. A ideia central é tornar o mascaramento (LGPD)
VISÍVEL e VERIFICÁVEL:
  - o app conecta como BANK_REPORTER e se RECUSA a rodar com papel privilegiado;
  - a aba "Privacidade" checa os DADOS (não o papel declarado) para provar que
    birth_date e partner_account chegam mascarados;
  - mostra o que a máscara preserva (faixa etária, ano de nascimento,
    contrapartes frequentes em hash).

Execução: veja README (seção Dashboard). Backend: DASHBOARD_BACKEND=snowflake|duckdb.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402

import queries  # noqa: E402
from backend import get_backend  # noqa: E402
from logic import EXPECTED_ROLE, fmt_int, fmt_money, is_privileged_role, masking_status  # noqa: E402

CURRENCY = "Kč"  # coroa tcheca: o Berka é um banco da República Tcheca

st.set_page_config(page_title="Bank Lakehouse", page_icon="🏦", layout="wide")


@st.cache_resource(show_spinner=False)
def backend():
    return get_backend()


@st.cache_data(ttl=300, show_spinner=False)
def run(name: str, **params):
    return backend().query(queries.render(name, **params))


@st.cache_data(ttl=300, show_spinner=False)
def run_privileged(name: str, **params):
    return backend().query_privileged(queries.render(name, **params))


# ------------------------------------------------------------------ conexão
try:
    be = backend()
    role = be.current_role()
except Exception as exc:  # noqa: BLE001 - mostra a causa em vez de uma página em branco
    st.error(f"Não foi possível conectar ao backend de dados.\n\n`{type(exc).__name__}: {exc}`")
    st.stop()

if is_privileged_role(role) and os.getenv("ALLOW_PRIVILEGED") != "1":
    st.error(
        f"Este dashboard está conectado com o papel **{role}**, que enxerga dados sem máscara. "
        f"Um dashboard de consumo deve rodar com **{EXPECTED_ROLE}** (menor privilégio). "
        "Defina `SNOWFLAKE_ROLE` corretamente. Por segurança, o app não continua."
    )
    st.stop()

with st.sidebar:
    st.header("🏦 Bank Lakehouse")
    st.caption("Camada GOLD · banco Berka (1993–1998)")
    st.write(f"**Papel:** `{role}`")
    st.write(f"**Fonte:** {be.describe()}")
    if st.button("Atualizar dados"):
        st.cache_data.clear()
        st.rerun()
    st.caption("Consultas ficam em cache por 5 minutos para não acordar o warehouse à toa.")

st.title("Bank Lakehouse")
st.caption(f"Visão do analista · papel `{role}`")

tab_overview, tab_accounts, tab_credit, tab_privacy = st.tabs(
    ["Visão geral", "Contas", "Crédito", "Privacidade (LGPD)"]
)

# ------------------------------------------------------------- visão geral
with tab_overview:
    flows = run("kpi_flows").iloc[0]
    counts = run("kpi_counts").iloc[0]
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Transações", fmt_int(flows["transactions"]))
    c2.metric("Contas", fmt_int(counts["accounts"]))
    c3.metric("Clientes", fmt_int(counts["clients"]))
    c4.metric("Empréstimos", fmt_int(counts["loans"]), f"{fmt_money(counts['loan_amount'] / 1e6)} mi {CURRENCY}")
    c5.metric("Fluxo líquido", f"{fmt_money((flows['total_credits'] - flows['total_debits']) / 1e6)} mi {CURRENCY}")
    st.caption(f"Período: {flows['first_day']} a {flows['last_day']}")

    monthly = run("monthly_flows")
    fig = px.bar(
        monthly, x="month", y=["credits", "debits"], barmode="group",
        title="Créditos e débitos por mês", labels={"value": CURRENCY, "month": "", "variable": ""},
    )
    st.plotly_chart(fig, width="stretch")
    st.plotly_chart(
        px.line(monthly, x="month", y="net_flow", title="Fluxo líquido por mês", labels={"net_flow": CURRENCY, "month": ""}),
        width="stretch",
    )

# ------------------------------------------------------------------ contas
with tab_accounts:
    accounts = run("accounts")
    labels = {int(r.account_id): f"conta {int(r.account_id)} — {r.region}" for r in accounts.itertuples()}
    account_id = st.selectbox("Conta", list(labels), format_func=labels.get)
    monthly_acc = run("account_monthly", account_id=account_id)
    meta = accounts[accounts["account_id"] == account_id].iloc[0]
    st.caption(f"{meta['district_name']} · {meta['region']} · extrato: {meta['statement_frequency']}")
    if monthly_acc.empty:
        st.info("Esta conta não tem transações.")
    else:
        st.plotly_chart(
            px.line(monthly_acc, x="transacted_month", y="closing_balance", markers=True,
                    title="Saldo ao fim de cada mês", labels={"closing_balance": CURRENCY, "transacted_month": ""}),
            width="stretch",
        )
        st.plotly_chart(
            px.bar(monthly_acc, x="transacted_month", y=["total_credits", "total_debits"], barmode="group",
                   title="Entradas e saídas por mês", labels={"value": CURRENCY, "transacted_month": "", "variable": ""}),
            width="stretch",
        )
        st.caption(
            "O saldo de fim de mês é o da última transação do mês; dentro do mesmo dia a ordem é ambígua na fonte."
        )

# ----------------------------------------------------------------- crédito
with tab_credit:
    by_status = run("loans_by_status")
    left, right = st.columns(2)
    left.plotly_chart(
        px.bar(by_status, x="status_description", y="loans", title="Empréstimos por situação", labels={"status_description": "", "loans": "contratos"}),
        width="stretch",
    )
    right.plotly_chart(
        px.bar(by_status, x="status_description", y="avg_repaid_ratio", title="Razão média paga / devida",
               labels={"status_description": "", "avg_repaid_ratio": "pago ÷ devido"}),
        width="stretch",
    )
    st.caption(
        "Contratos finalizados e pagos (FINISHED_OK) devolvem ~100% do devido; os finalizados e não pagos ficam "
        "bem abaixo. É o sinal que separa bons e maus pagadores."
    )
    st.subheader("Carteira por região e situação")
    st.dataframe(run("loan_portfolio_region"), width="stretch", hide_index=True)

# -------------------------------------------------------------- privacidade
with tab_privacy:
    st.subheader("O que este papel enxerga")
    clients = run("clients_sample")
    partners = run("partner_sample")
    status = masking_status(clients, partners)

    if not status["verifiable"]:
        st.info("Sem linhas suficientes para verificar o mascaramento.")
    elif status["all_masked"]:
        st.success(f"Mascaramento ativo para `{role}`: os dados abaixo foram verificados, não apenas declarados.")
    else:
        st.error(f"Atenção: `{role}` está vendo dados SEM máscara. Verifique as masking policies.")

    check_birth, check_partner = st.columns(2)
    check_birth.write(
        ("✅" if status["birth_date_masked"] else "⚠️")
        + " **birth_date** generalizada para 1º de janeiro do ano"
    )
    check_partner.write(
        ("✅" if status["partner_account_masked"] else "⚠️")
        + " **partner_account** em hash SHA-256"
    )

    left, right = st.columns(2)
    left.markdown("**Clientes** (`GOLD.dim_clients`)")
    left.dataframe(clients.head(10), width="stretch", hide_index=True)
    right.markdown("**Contrapartes** (`GOLD.fct_transactions`)")
    right.dataframe(partners.head(10)[["trans_id", "transacted_on", "amount", "partner_account"]], width="stretch", hide_index=True)

    st.subheader("O que a máscara preserva")
    st.write(
        "Mascarar não é inutilizar o dado: dá para analisar por faixa etária, por ano de nascimento e "
        "ver quais contas externas concentram pagamentos, sem expor datas exatas nem números de conta."
    )
    a, b = st.columns(2)
    a.plotly_chart(
        px.bar(run("age_distribution"), x="age_band", y="clients", color="sex", barmode="group", title="Clientes por faixa etária e sexo"),
        width="stretch",
    )
    b.plotly_chart(
        px.bar(run("birth_year_distribution"), x="birth_year", y="clients", title="Clientes por ano de nascimento"),
        width="stretch",
    )
    st.markdown("**Contrapartes mais frequentes** (hash estável: mesma conta externa = mesmo hash)")
    st.dataframe(run("top_counterparties"), width="stretch", hide_index=True)

    if be.supports_compare:
        st.divider()
        if st.toggle("Comparar com a visão privilegiada (somente demonstração)"):
            st.warning(
                "Em produção nenhum dashboard deveria ter acesso privilegiado. Esta comparação existe só para "
                "mostrar o efeito das policies lado a lado."
            )
            priv_clients = run_privileged("clients_sample").head(10)
            priv_partners = run_privileged("partner_sample").head(10)
            c_left, c_right = st.columns(2)
            c_left.markdown(f"**Analista (`{role}`)**")
            c_left.dataframe(clients.head(10)[["client_id", "sex", "birth_date", "age_band"]], width="stretch", hide_index=True)
            c_left.dataframe(partners.head(10)[["trans_id", "partner_account"]], width="stretch", hide_index=True)
            c_right.markdown("**Privilegiado (dado real)**")
            c_right.dataframe(priv_clients[["client_id", "sex", "birth_date", "age_band"]], width="stretch", hide_index=True)
            c_right.dataframe(priv_partners[["trans_id", "partner_account"]], width="stretch", hide_index=True)
