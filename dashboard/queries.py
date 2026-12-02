"""Consultas do dashboard. SQL portável (roda no Snowflake e no DuckDB demo).

O dashboard lê só marts pequenos e já agregados (agg_*), e consulta a tabela
de fatos de 1 milhão de linhas apenas com LIMIT ou agregação: em Snowflake
isso é custo de warehouse. Parâmetros são SEMPRE inteiros (coagidos com int()),
então não há como injetar SQL por eles.
"""
from __future__ import annotations

QUERIES = {
    "kpi_flows": """
        select sum(transactions_count) as transactions,
               sum(total_credits) as total_credits,
               sum(total_debits) as total_debits,
               min(transacted_on) as first_day,
               max(transacted_on) as last_day
        from GOLD.agg_daily_flows""",
    "kpi_counts": """
        select (select count(*) from GOLD.dim_accounts) as accounts,
               (select count(*) from GOLD.dim_clients) as clients,
               (select count(*) from GOLD.fct_loans) as loans,
               (select sum(loan_amount) from GOLD.fct_loans) as loan_amount""",
    "monthly_flows": """
        select date_trunc('month', transacted_on) as month,
               sum(total_credits) as credits,
               sum(total_debits) as debits,
               sum(net_flow) as net_flow,
               sum(transactions_count) as transactions
        from GOLD.agg_daily_flows
        group by 1
        order by 1""",
    "accounts": """
        select account_id, district_name, region, statement_frequency
        from GOLD.dim_accounts
        order by account_id""",
    "account_monthly": """
        select transacted_month, total_credits, total_debits, net_flow, closing_balance
        from GOLD.agg_account_monthly
        where account_id = {account_id}
        order by transacted_month""",
    "loans_by_status": """
        select status_description,
               count(*) as loans,
               sum(loan_amount) as total_amount,
               round(avg(repaid_ratio), 3) as avg_repaid_ratio
        from GOLD.fct_loans
        group by 1
        order by 1""",
    "loan_portfolio_region": """
        select region, status_description, loans_count, total_amount, avg_repaid_ratio
        from GOLD.agg_loan_portfolio
        order by region, status_description""",
    # --- Privacidade (LGPD) -------------------------------------------------
    "clients_sample": """
        select client_id, sex, birth_date, age_band, district_id, region
        from GOLD.dim_clients
        order by client_id
        limit 200""",
    "partner_sample": """
        select trans_id, account_id, transacted_on, amount, partner_bank, partner_account
        from GOLD.fct_transactions
        where partner_account is not null
        order by trans_id
        limit 200""",
    "age_distribution": """
        select age_band, sex, count(*) as clients
        from GOLD.dim_clients
        group by 1, 2
        order by 1, 2""",
    "birth_year_distribution": """
        select extract(year from birth_date) as birth_year, count(*) as clients
        from GOLD.dim_clients
        group by 1
        order by 1""",
    "top_counterparties": """
        select partner_account, count(*) as payments, sum(amount) as total_amount
        from GOLD.fct_transactions
        where partner_account is not null
        group by 1
        order by payments desc, partner_account
        limit 10""",
}


def render(name: str, **params) -> str:
    """Devolve o SQL de `name`, preenchendo parâmetros (apenas inteiros)."""
    sql = QUERIES[name]
    return sql.format(**{key: int(value) for key, value in params.items()})
