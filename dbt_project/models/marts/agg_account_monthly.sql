-- Uma linha por conta e mês. closing_balance é o saldo da última transação
-- do mês; dentro do MESMO dia a ordem das transações é ambígua na fonte (o
-- trans_id não é cronológico), então o desempate por trans_id é uma convenção.
with monthly as (
    select
        account_id,
        transacted_month,
        count(*)                                                    as transactions_count,
        sum(case when direction = 'CREDIT' then amount else 0 end)  as total_credits,
        sum(case when direction = 'DEBIT' then amount else 0 end)   as total_debits,
        sum(signed_amount)                                          as net_flow
    from {{ ref('fct_transactions') }}
    group by account_id, transacted_month
),

closing as (
    select account_id, transacted_month, balance_after as closing_balance
    from {{ ref('fct_transactions') }}
    qualify row_number() over (
        partition by account_id, transacted_month order by transacted_on desc, trans_id desc
    ) = 1
)

select
    m.account_id,
    m.transacted_month,
    m.transactions_count,
    m.total_credits,
    m.total_debits,
    m.net_flow,
    c.closing_balance
from monthly as m
inner join closing as c
    on c.account_id = m.account_id and c.transacted_month = m.transacted_month
