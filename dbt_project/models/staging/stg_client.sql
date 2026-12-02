-- birth_number = AAMMDD para homens e AA(MM+50)DD para mulheres: o MESMO campo
-- carrega data de nascimento E sexo. Aqui ele é decodificado e DESCARTADO:
-- nenhuma tabela downstream recebe o valor cru (minimização de dados, LGPD).
with decoded as (
    select
        client_id,
        district_id,
        substr(birth_number, 1, 2)                 as yy,
        try_to_number(substr(birth_number, 3, 2))  as month_raw,
        substr(birth_number, 5, 2)                 as dd,
        _loaded_at,
        _file_row_number
    from {{ source('bronze', 'client') }}
    where try_to_number(client_id) is not null
)

select
    try_to_number(client_id)    as client_id,
    try_to_number(district_id)  as district_id,
    case
        when month_raw > 50 then 'F'
        when month_raw is not null then 'M'
    end                         as sex,
    try_to_date(
        '19' || yy
        || lpad((case when month_raw > 50 then month_raw - 50 else month_raw end)::varchar, 2, '0')
        || dd,
        'YYYYMMDD'
    )                           as birth_date
from decoded
qualify row_number() over (partition by client_id order by _loaded_at desc, _file_row_number desc) = 1
