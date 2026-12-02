-- Mart de consumo para BI: uma linha por dia, já agregada.
select
    transacted_on,
    count(*)                                                    as transactions_count,
    count(distinct account_id)                                  as active_accounts,
    sum(case when direction = 'CREDIT' then amount else 0 end)  as total_credits,
    sum(case when direction = 'DEBIT' then amount else 0 end)   as total_debits,
    sum(signed_amount)                                          as net_flow
from {{ ref('fct_transactions') }}
group by transacted_on
