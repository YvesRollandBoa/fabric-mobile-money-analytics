-- Dimension client, enrichie des attributs de sa zone, plus un membre « Client inconnu »
-- qui reçoit les transactions dont le client est absent du référentiel (client_connu = false en Silver).
with clients as (
    select * from {{ ref('stg_clients') }}
),

zones as (
    select * from {{ ref('stg_zones') }}
)

select
    c.client_id,
    c.segment,
    c.tranche_age,
    c.niveau_kyc,
    c.date_inscription,
    c.zone_code,
    z.zone_nom,
    z.region,
    cast(case when z.est_abidjan = 1 then 'Abidjan' else 'Intérieur' end as varchar(20)) as localisation
from clients as c
left join zones as z
    on c.zone_code = z.zone_code

union all

select
    'INCONNU' as client_id,
    'Inconnu' as segment,
    'Inconnu' as tranche_age,
    cast(null as int) as niveau_kyc,
    cast(null as date) as date_inscription,
    cast(null as varchar(20)) as zone_code,
    'Inconnue' as zone_nom,
    'Inconnue' as region,
    cast('Inconnue' as varchar(20)) as localisation
