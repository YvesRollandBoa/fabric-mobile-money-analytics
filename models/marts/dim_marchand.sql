-- Dimension marchand (commerces et facturiers), enrichie des attributs de sa zone
with marchands as (
    select * from {{ ref('stg_marchands') }}
),

zones as (
    select * from {{ ref('stg_zones') }}
)

select
    m.marchand_id,
    m.nom_commercial,
    m.categorie,
    m.zone_code,
    z.zone_nom,
    z.region,
    cast(case when z.est_abidjan = 1 then 'Abidjan' else 'Intérieur' end as varchar(20)) as localisation
from marchands as m
left join zones as z
    on m.zone_code = z.zone_code
