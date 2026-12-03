-- Rapprochement : la table de faits doit compter exactement autant de lignes que silver_transactions.
-- Le test échoue (renvoie une ligne) en cas de perte ou de duplication entre Silver et Gold.
with fait as (
    select count(*) as nb from {{ ref('fact_transactions') }}
),

silver as (
    select count(*) as nb from {{ source('silver', 'silver_transactions') }}
)

select
    fait.nb as lignes_fact,
    silver.nb as lignes_silver
from fait
cross join silver
where fait.nb <> silver.nb
