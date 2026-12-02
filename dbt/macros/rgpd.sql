{#-
  RGPD, droit à l'effacement (art. 17) : les clients ayant une suppression (op = 'D') dans le CDC sont « oubliés »
  dès l'entrée de Silver, même si la purge Bronze (src/neoretail/rgpd.py) n'est pas encore passée :
    - référentiel et mises à jour CDC : lignes du client supprimées (seule la trace de suppression est gardée) ;
    - transactions (commandes, ventes, clickstream) : conservées mais anonymisées (customer_id_hash -> NULL,
      rattachées au membre UNKNOWN en Gold). Les montants et les KPI ne changent pas.
  Une suppression l'emporte sur une mise à jour de même horodatage (CDC du pack sur un seul change_ts).
-#}
{% macro erased_customers() -%}
    (select distinct customer_id_hash from {{ source('bronze', 'customer_updates') }}
     where op = 'D' and customer_id_hash is not null)
{%- endmacro %}

{% macro forget_erased(column='customer_id_hash') -%}
    case when {{ column }} in {{ erased_customers() }} then null else {{ column }} end
{%- endmacro %}
