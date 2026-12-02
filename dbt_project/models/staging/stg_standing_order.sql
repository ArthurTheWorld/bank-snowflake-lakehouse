-- Ordens permanentes (débitos automáticos recorrentes). k_symbol vem como
-- ' ' (um espaço) quando não há finalidade; nullif(trim()) trata ''/' ' igual.
select
    try_to_number(order_id)              as order_id,
    try_to_number(account_id)            as account_id,
    bank_to                              as partner_bank,
    account_to                           as partner_account,
    try_to_decimal(amount, 12, 2)        as amount,
    case nullif(trim(k_symbol), '')
        when 'SIPO'     then 'HOUSEHOLD'
        when 'POJISTNE' then 'INSURANCE'
        when 'LEASING'  then 'LEASING'
        when 'UVER'     then 'LOAN_PAYMENT'
    end                                  as purpose
from {{ source('bronze', 'standing_order') }}
where try_to_number(order_id) is not null
qualify row_number() over (partition by order_id order by _loaded_at desc, _file_row_number desc) = 1
