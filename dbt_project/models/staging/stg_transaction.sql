{{ config(materialized='incremental', unique_key='trans_id', incremental_strategy='merge') }}

-- Tabela de fatos do banco (1,05 milhão de linhas) e a única que chega em
-- fluxo. Incremental com merge por trans_id + janela de segurança.
--
-- Quirks REAIS do dataset tratados aqui:
--  * type traz 'VYBER' (16.666 linhas), valor que a documentação oficial não
--    cita (ela só lista PRIJEM e VYDAJ). Tratamos como débito (saque).
--  * operation vem vazio em todas as linhas de juros creditados.
--  * k_symbol (e bank/account) usam '' e ' ' para "sem informação".
with src as (
    select * from {{ source('bronze', 'transactions') }}
    {{ incremental_loaded_filter() }}
)

select
    try_to_number(trans_id)                       as trans_id,
    try_to_number(account_id)                     as account_id,
    try_to_date('19' || trans_date, 'YYYYMMDD')   as transacted_on,
    trans_type                                    as type_code,
    case trans_type
        when 'PRIJEM' then 'CREDIT'
        when 'VYDAJ'  then 'DEBIT'
        when 'VYBER'  then 'DEBIT'
    end                                           as direction,
    case nullif(trim(operation), '')
        when 'VKLAD'          then 'CASH_DEPOSIT'
        when 'VYBER'          then 'CASH_WITHDRAWAL'
        when 'VYBER KARTOU'   then 'CARD_WITHDRAWAL'
        when 'PREVOD Z UCTU'  then 'INCOMING_TRANSFER'
        when 'PREVOD NA UCET' then 'OUTGOING_TRANSFER'
    end                                           as operation_desc,
    try_to_decimal(amount, 14, 2)                 as amount,
    try_to_decimal(balance, 14, 2)                as balance,
    nullif(trim(k_symbol), '')                    as category_code,
    case nullif(trim(k_symbol), '')
        when 'UROK'        then 'INTEREST_CREDITED'
        when 'SLUZBY'      then 'STATEMENT_FEE'
        when 'SIPO'        then 'HOUSEHOLD_PAYMENT'
        when 'DUCHOD'      then 'PENSION'
        when 'POJISTNE'    then 'INSURANCE'
        when 'UVER'        then 'LOAN_PAYMENT'
        when 'SANKC. UROK' then 'PENALTY_INTEREST'
    end                                           as category,
    nullif(trim(partner_bank), '')                as partner_bank,
    nullif(trim(partner_account), '')             as partner_account,
    _loaded_at
from src
where try_to_number(trans_id) is not null
qualify row_number() over (
    partition by trans_id order by _loaded_at desc, _file_row_number desc
) = 1
