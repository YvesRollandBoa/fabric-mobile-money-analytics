select
    agent_id,
    zone_code,
    type_point,
    date_ouverture
from {{ source('silver', 'silver_agents') }}
