{{ config(
    materialized='table',
    post_hook=[
        "{{ apply_masking_policy('birth_date', 'mask_birth_date') }}"
    ]
) }}

-- birth_date sai generalizada (1º de janeiro do ano) para quem não é
-- BANK_TRANSFORMER (ver infra/snowflake/03_governance.sql). age_band é
-- calculada ANTES do mascaramento e preserva análise por faixa etária.
-- Idade aproximada: diferença de anos-calendário até o fim do dataset.
select
    c.client_id,
    c.sex,
    c.birth_date,
    case
        when datediff('year', c.birth_date, '1998-12-31'::date) < 25 then '<25'
        when datediff('year', c.birth_date, '1998-12-31'::date) < 35 then '25-34'
        when datediff('year', c.birth_date, '1998-12-31'::date) < 45 then '35-44'
        when datediff('year', c.birth_date, '1998-12-31'::date) < 55 then '45-54'
        when datediff('year', c.birth_date, '1998-12-31'::date) < 65 then '55-64'
        else '65+'
    end as age_band,
    c.district_id,
    d.region
from {{ ref('stg_client') }} as c
left join {{ ref('stg_district') }} as d on d.district_id = c.district_id
