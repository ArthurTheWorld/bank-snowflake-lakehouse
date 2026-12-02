{{ config(
    materialized='incremental',
    unique_key='trans_id',
    incremental_strategy='merge',
    cluster_by=['transacted_on'],
    post_hook=[
        "{{ apply_masking_policy('partner_account', 'mask_account_ref') }}"
    ]
) }}

-- Grão: uma transação. Incremental (merge por trans_id) porque é a tabela
-- que cresce; cluster_by na data porque quase toda consulta filtra período.
-- partner_account (conta da contraparte) sai em hash SHA-256 para papéis
-- sem privilégio; o hash é estável, então "quantos pagamentos para a mesma
-- conta externa" continua respondível.
select
    trans_id,
    account_id,
    transacted_on,
    date_trunc('month', transacted_on)                      as transacted_month,
    direction,
    type_code,
    operation_desc,
    category,
    amount,
    case when direction = 'CREDIT' then amount else -amount end as signed_amount,
    balance                                                 as balance_after,
    partner_bank,
    partner_account,
    _loaded_at
from {{ ref('stg_transaction') }}
{{ incremental_loaded_filter() }}
