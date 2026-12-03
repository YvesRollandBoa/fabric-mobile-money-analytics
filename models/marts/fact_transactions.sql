-- Table de faits : une ligne par transaction valide.
-- Les transactions d'un client absent du référentiel sont rattachées au membre « INCONNU » de dim_client.
select
    t.transaction_id,
    t.date_transaction,
    t.horodatage,
    datepart(hour, t.horodatage) as heure,
    case when t.client_connu = 1 then t.client_id else 'INCONNU' end as client_id,
    t.destinataire_client_id,
    t.agent_id,
    t.marchand_id,
    t.type_operation,
    t.canal,
    t.statut,
    t.montant,
    t.frais_client,
    t.commission_marchand,
    t.client_connu,
    t.est_arrivee_tardive
from {{ ref('stg_transactions') }} as t
