select e.event_id
from {{ ref('fct_payment_events') }} as e
left join {{ ref('fct_settlement_recon') }} as r on e.event_id = r.event_id
where
    e.is_settleable
    and r.event_id is null
