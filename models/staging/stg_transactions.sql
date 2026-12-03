-- Transactions Silver, sans les colonnes techniques de traçabilité
select
    transaction_id,
    horodatage,
    date_transaction,
    client_id,
    client_connu,
    type_operation,
    montant,
    frais_client,
    commission_marchand,
    canal,
    statut,
    agent_id,
    marchand_id,
    destinataire_client_id,
    est_arrivee_tardive
from {{ source('silver', 'silver_transactions') }}
