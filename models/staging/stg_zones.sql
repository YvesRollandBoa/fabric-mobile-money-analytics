select
    zone_code,
    zone_nom,
    region,
    latitude,
    longitude,
    population_2021,
    est_abidjan
from {{ source('silver', 'silver_zones') }}
