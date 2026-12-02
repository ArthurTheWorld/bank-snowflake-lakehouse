select
    district_id,
    district_name,
    region,
    inhabitants,
    cities,
    urban_inhabitants_pct,
    average_salary,
    unemployment_rate_95,
    unemployment_rate_96,
    entrepreneurs_per_1000,
    crimes_95,
    crimes_96,
    round(crimes_96 * 1000.0 / nullif(inhabitants, 0), 2) as crimes_96_per_1000
from {{ ref('stg_district') }}
