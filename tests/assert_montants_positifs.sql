-- Règle métier : un montant est strictement positif, des frais et une commission ne sont jamais négatifs.
select
    transaction_id,
    montant,
    frais_client,
    commission_marchand
from {{ ref('fact_transactions') }}
where montant <= 0
   or frais_client < 0
   or commission_marchand < 0
