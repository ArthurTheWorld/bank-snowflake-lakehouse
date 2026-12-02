select
    try_to_number(loan_id)                  as loan_id,
    try_to_number(account_id)               as account_id,
    try_to_date('19' || granted_date, 'YYYYMMDD') as granted_on,
    try_to_decimal(amount, 12, 2)           as amount,
    try_to_number(duration)                 as duration_months,
    try_to_decimal(payments, 12, 2)         as monthly_payment,
    status                                  as status_code,
    case status
        when 'A' then 'FINISHED_OK'
        when 'B' then 'FINISHED_NOT_PAID'
        when 'C' then 'RUNNING_OK'
        when 'D' then 'RUNNING_IN_DEBT'
        else status
    end                                     as status_description
from {{ source('bronze', 'loan') }}
where try_to_number(loan_id) is not null
qualify row_number() over (partition by loan_id order by _loaded_at desc, _file_row_number desc) = 1
