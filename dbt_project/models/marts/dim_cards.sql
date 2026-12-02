select
    c.card_id,
    c.card_type,
    c.issued_at,
    d.account_id,
    d.client_id
from {{ ref('stg_card') }} as c
left join {{ ref('stg_disposition') }} as d on d.disp_id = c.disp_id
