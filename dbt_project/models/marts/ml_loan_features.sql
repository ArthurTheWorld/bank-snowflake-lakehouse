-- Grão: um empréstimo. Features para prever calote (is_bad_loan) SEM vazamento:
-- tudo que vem de transações usa só linhas ANTERIORES à data de concessão
-- (transacted_on < granted_on). Nada de repaid_ratio nem status: ambos são
-- consequência do desfecho que se quer prever.
-- Compatível com Snowflake e DuckDB (meses por year()/month(), sem DATEDIFF).
with loans as (
    select
        l.loan_id,
        l.account_id,
        l.granted_on,
        l.loan_amount,
        l.duration_months,
        l.monthly_payment,
        l.is_bad_loan,
        l.region,
        l.district_id
    from {{ ref('fct_loans') }} as l
),

history as (
    select
        l.loan_id,
        count(*)                                                           as txn_count_prior,
        min(t.transacted_on)                                               as first_txn_on,
        avg(t.balance_after)                                               as avg_balance_prior,
        min(t.balance_after)                                               as min_balance_prior,
        avg(case when t.balance_after < 0 then 1.0 else 0.0 end)           as share_negative_balance_prior,
        sum(case when t.direction = 'CREDIT' then t.amount else 0 end)     as credits_prior,
        sum(case when t.direction = 'DEBIT' then t.amount else 0 end)      as debits_prior
    from loans as l
    inner join {{ ref('fct_transactions') }} as t
        on t.account_id = l.account_id and t.transacted_on < l.granted_on
    group by l.loan_id
),

last_balance as (
    select l.loan_id, t.balance_after as last_balance_prior
    from loans as l
    inner join {{ ref('fct_transactions') }} as t
        on t.account_id = l.account_id and t.transacted_on < l.granted_on
    qualify row_number() over (
        partition by l.loan_id order by t.transacted_on desc, t.trans_id desc
    ) = 1
),

joined as (
    select
        l.*,
        coalesce(h.txn_count_prior, 0) as txn_count_prior,
        h.avg_balance_prior,
        h.min_balance_prior,
        h.share_negative_balance_prior,
        b.last_balance_prior,
        h.credits_prior,
        h.debits_prior,
        case
            when h.first_txn_on is null then 0
            else greatest(1, (year(l.granted_on) - year(h.first_txn_on)) * 12
                              + month(l.granted_on) - month(h.first_txn_on))
        end as history_months
    from loans as l
    left join history as h on h.loan_id = l.loan_id
    left join last_balance as b on b.loan_id = l.loan_id
)

select
    j.loan_id,
    j.account_id,
    j.granted_on,
    j.is_bad_loan,
    j.loan_amount,
    j.duration_months,
    j.monthly_payment,
    j.txn_count_prior,
    j.history_months,
    j.avg_balance_prior,
    j.min_balance_prior,
    j.last_balance_prior,
    j.share_negative_balance_prior,
    j.credits_prior / nullif(j.history_months, 0)                               as avg_monthly_credit_prior,
    j.debits_prior / nullif(j.history_months, 0)                                as avg_monthly_debit_prior,
    j.monthly_payment / nullif(j.credits_prior / nullif(j.history_months, 0), 0) as payment_to_income,
    j.loan_amount / nullif(j.avg_balance_prior, 0)                              as loan_to_avg_balance,
    j.region,
    d.average_salary,
    d.unemployment_rate_95,
    d.crimes_96_per_1000
from joined as j
left join {{ ref('dim_districts') }} as d on d.district_id = j.district_id
