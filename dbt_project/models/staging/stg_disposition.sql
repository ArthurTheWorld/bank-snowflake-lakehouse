-- Liga cliente a conta. OWNER é o titular (um por conta); DISPONENT pode movimentar.
select
    try_to_number(disp_id)     as disp_id,
    try_to_number(client_id)   as client_id,
    try_to_number(account_id)  as account_id,
    disp_type                  as disposition_type
from {{ source('bronze', 'disposition') }}
where try_to_number(disp_id) is not null
qualify row_number() over (partition by disp_id order by _loaded_at desc, _file_row_number desc) = 1
