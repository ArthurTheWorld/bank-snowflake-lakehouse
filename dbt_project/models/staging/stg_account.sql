-- Datas do Berka são AAMMDD (1993-1998): prefixamos '19' para formar AAAAMMDD.
select
    try_to_number(account_id)    as account_id,
    try_to_number(district_id)   as district_id,
    case frequency
        when 'POPLATEK MESICNE'   then 'MONTHLY'
        when 'POPLATEK TYDNE'     then 'WEEKLY'
        when 'POPLATEK PO OBRATU' then 'AFTER_TRANSACTION'
        else frequency  -- valor novo/inesperado aparece no teste accepted_values
    end                          as statement_frequency,
    try_to_date('19' || opened_date, 'YYYYMMDD') as opened_on
from {{ source('bronze', 'account') }}
where try_to_number(account_id) is not null
qualify row_number() over (partition by account_id order by _loaded_at desc, _file_row_number desc) = 1
