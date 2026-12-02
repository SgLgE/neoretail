{#-
  Référentiel Bronze : ne garder que le dernier snapshot complet (partition la plus récente).
  La partition 'unknown' (date illisible) n'existe que pour les faits datés, on l'exclut par sécurité.
-#}
{% macro latest_snapshot(table_name) -%}
    select * from {{ source('bronze', table_name) }}
    where _partition_date = (
        select max(_partition_date) from {{ source('bronze', table_name) }}
        where _partition_date <> 'unknown'
    )
{%- endmacro %}

{#- Clé de substitution : hash md5 de la clé naturelle (stable entre runs, pas de séquence à gérer) -#}
{% macro surrogate_key(column) -%}
    md5(cast({{ column }} as varchar))
{%- endmacro %}

{#- Clé date AAAAMMJJ (entier) vers dim_date -#}
{% macro date_key(column) -%}
    cast(strftime(cast({{ column }} as date), '%Y%m%d') as integer)
{%- endmacro %}
