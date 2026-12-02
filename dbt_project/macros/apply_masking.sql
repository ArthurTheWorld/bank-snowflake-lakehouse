{#- Anexa uma masking policy (criada em infra/snowflake/03_governance.sql) a
    uma coluna da relação atual. FORCE troca a política se já existir uma,
    o que torna o post-hook idempotente em runs incrementais e full-refresh. -#}
{% macro apply_masking_policy(column, policy) %}
    alter table {{ this }} modify column {{ column }}
        set masking policy {{ target.database }}.governance.{{ policy }} force
{% endmacro %}
