-- Grão: um empréstimo (no máximo um por conta). repaid_ratio compara o que
-- já foi pago (débitos categoria LOAN_PAYMENT) com o total devido
-- (parcela x prazo). Para empréstimos já finalizados e pagos (status A) a
-- razão deve ficar perto de 1; é o sinal que separa bons de maus pagadores.
with repaid as (
    select account_id, sum(amount) as total_repaid
    from {{ ref('stg_transaction') }}
    where category = 'LOAN_PAYMENT' and direction = 'DEBIT'
    group by account_id
)

select
    l.loan_id,
    l.account_id,
    a.district_id,
    d.region,
    l.granted_on,
    l.amount                                   as loan_amount,
    l.duration_months,
    l.monthly_payment,
    l.monthly_payment * l.duration_months      as total_to_repay,
    l.status_code,
    l.status_description,
    l.status_code in ('B', 'D')                as is_bad_loan,
    l.status_code in ('C', 'D')                as is_running,
    coalesce(r.total_repaid, 0)                as total_repaid,
    round(coalesce(r.total_repaid, 0) / nullif(l.monthly_payment * l.duration_months, 0), 4) as repaid_ratio
from {{ ref('stg_loan') }} as l
left join {{ ref('stg_account') }} as a on a.account_id = l.account_id
left join {{ ref('stg_district') }} as d on d.district_id = a.district_id
left join repaid as r on r.account_id = l.account_id
