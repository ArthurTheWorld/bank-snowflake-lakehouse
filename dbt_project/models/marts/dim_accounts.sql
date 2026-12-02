-- Uma linha por conta. O titular (OWNER) é único por conta no dataset.
select
    a.account_id,
    a.district_id,
    d.district_name,
    d.region,
    a.statement_frequency,
    a.opened_on,
    o.client_id as owner_client_id
from {{ ref('stg_account') }} as a
left join {{ ref('stg_district') }} as d on d.district_id = a.district_id
left join {{ ref('stg_disposition') }} as o
    on o.account_id = a.account_id and o.disposition_type = 'OWNER'
