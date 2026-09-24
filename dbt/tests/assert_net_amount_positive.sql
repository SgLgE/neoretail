-- Test singulier : aucune vente Gold avec un montant net négatif
select * from {{ ref('fct_sales') }} where net_amount < 0
