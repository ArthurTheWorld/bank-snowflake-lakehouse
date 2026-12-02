select
    try_to_number(card_id)  as card_id,
    try_to_number(disp_id)  as disp_id,
    card_type,
    try_to_timestamp_ntz('19' || issued, 'YYYYMMDD HH24:MI:SS') as issued_at
from {{ source('bronze', 'card') }}
where try_to_number(card_id) is not null
qualify row_number() over (partition by card_id order by _loaded_at desc, _file_row_number desc) = 1
