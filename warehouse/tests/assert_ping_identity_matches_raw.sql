select ping.ping_id, ping.raw_result_id
from {{ ref('stg_ping_observations') }} as ping
join {{ ref('stg_raw_results') }} as raw using (raw_result_id)
where (ping.measurement_id, ping.probe_id, ping.event_time, ping.received_at)
    is distinct from (raw.measurement_id, raw.probe_id, raw.event_time, raw.received_at)
