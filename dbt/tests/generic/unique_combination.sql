{#- Unicité d'une combinaison de colonnes (équivalent de dbt_utils.unique_combination_of_columns, sans package) -#}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
