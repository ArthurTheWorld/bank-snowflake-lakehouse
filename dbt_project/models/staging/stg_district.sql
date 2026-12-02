-- Dimensão estática. '?' (um distrito tem A12 e A15 desconhecidos) vira NULL
-- porque try_to_* devolve NULL em vez de falhar.
select
    try_to_number(district_id)                         as district_id,
    district_name,
    region,
    try_to_number(inhabitants)                         as inhabitants,
    try_to_number(municipalities_under_500)            as municipalities_under_500,
    try_to_number(municipalities_500_1999)             as municipalities_500_1999,
    try_to_number(municipalities_2000_9999)            as municipalities_2000_9999,
    try_to_number(municipalities_over_10000)           as municipalities_over_10000,
    try_to_number(cities)                              as cities,
    try_to_decimal(urban_inhabitants_pct, 5, 1)        as urban_inhabitants_pct,
    try_to_number(average_salary)                      as average_salary,
    try_to_decimal(unemployment_rate_95, 5, 2)         as unemployment_rate_95,
    try_to_decimal(unemployment_rate_96, 5, 2)         as unemployment_rate_96,
    try_to_number(entrepreneurs_per_1000)              as entrepreneurs_per_1000,
    try_to_number(crimes_95)                           as crimes_95,
    try_to_number(crimes_96)                           as crimes_96
from {{ source('bronze', 'district') }}
where try_to_number(district_id) is not null
qualify row_number() over (partition by district_id order by _loaded_at desc, _file_row_number desc) = 1
