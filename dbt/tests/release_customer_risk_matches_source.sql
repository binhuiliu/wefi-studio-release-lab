select coalesce(input.id, modeled.customer_id) as customer_id
from {{ source('ods', 'release_customer') }} as input
full outer join {{ ref('release_customer_risk') }} as modeled
    on input.id = modeled.customer_id
where input.id is null
   or modeled.customer_id is null
   or input.risk_level is distinct from modeled.risk_level
   or input.source_system is distinct from modeled.source_system
