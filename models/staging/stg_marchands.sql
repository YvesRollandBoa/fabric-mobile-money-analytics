select
    marchand_id,
    nom_commercial,
    categorie,
    zone_code
from {{ source('silver', 'silver_marchands') }}
