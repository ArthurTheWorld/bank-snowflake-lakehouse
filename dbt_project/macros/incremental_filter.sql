{#- Filtro incremental com janela de segurança (lookback).

    Pipes diferentes (e arquivos diferentes do mesmo pipe) confirmam suas
    transações fora de ordem: uma linha com _loaded_at MENOR que o máximo
    já processado ainda pode aparecer depois da última execução do dbt. Um
    filtro "> max(_loaded_at)" puro perderia essas linhas em silêncio.
    Reprocessar a última hora é seguro porque os modelos usam merge por
    chave única, então reler a mesma linha não duplica nada. -#}
{% macro incremental_loaded_filter(column='_loaded_at') %}
    {% if is_incremental() %}
    where {{ column }} > (
        select dateadd(hour, -{{ var('incremental_lookback_hours', 1) }},
                       coalesce(max({{ column }}), '1900-01-01'::timestamp_ntz))
        from {{ this }}
    )
    {% endif %}
{% endmacro %}
