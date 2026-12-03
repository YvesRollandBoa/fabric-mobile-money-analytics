-- Dimension agent (point de dépôt et de retrait), enrichie des attributs de sa zone
with agents as (
    select * from {{ ref('stg_agents') }}
),

zones as (
    select * from {{ ref('stg_zones') }}
)

select
    a.agent_id,
    a.type_point,
    a.date_ouverture,
    a.zone_code,
    z.zone_nom,
    z.region,
    cast(case when z.est_abidjan = 1 then 'Abidjan' else 'Intérieur' end as varchar(20)) as localisation
from agents as a
left join zones as z
    on a.zone_code = z.zone_code
