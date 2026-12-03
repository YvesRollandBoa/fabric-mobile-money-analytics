select
    client_id,
    zone_code,
    tranche_age,
    segment,
    niveau_kyc,
    date_inscription
from {{ source('silver', 'silver_clients') }}
