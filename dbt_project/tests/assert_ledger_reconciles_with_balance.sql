{{ config(severity='warn') }}

-- Invariante que NÃO depende da ordem das transações no mesmo dia (a ordem é
-- ambígua na fonte): o total movimentado de uma conta deve bater, com
-- tolerância de 1,00, com algum dos saldos registrados no último dia da conta.
-- No dataset original ~1,5% das contas (divergência de até ~2,7) violam isso;
-- fica como warn: o problema aparece em toda execução sem derrubar o pipeline.
with totals as (
    select
        account_id,
        sum(signed_amount) as total_movement,
        max(transacted_on) as last_day
    from {{ ref('fct_transactions') }}
    group by account_id
)

select t.account_id, t.total_movement, t.last_day
from totals as t
where not exists (
    select 1
    from {{ ref('fct_transactions') }} as f
    where f.account_id = t.account_id
      and f.transacted_on = t.last_day
      and abs(f.balance_after - t.total_movement) <= 1.00
)
