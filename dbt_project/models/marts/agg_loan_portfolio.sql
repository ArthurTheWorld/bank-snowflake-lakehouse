-- Carteira de crédito por região e situação do contrato.
select
    region,
    status_description,
    count(*)                              as loans_count,
    sum(loan_amount)                      as total_amount,
    round(avg(duration_months), 1)        as avg_duration_months,
    round(avg(repaid_ratio), 4)           as avg_repaid_ratio
from {{ ref('fct_loans') }}
group by region, status_description
