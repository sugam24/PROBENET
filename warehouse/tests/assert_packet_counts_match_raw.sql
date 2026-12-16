select ping.ping_id, ping.raw_result_id
from {{ ref('stg_ping_observations') }} as ping
join {{ ref('stg_raw_results') }} as raw using (raw_result_id)
where (ping.packets_sent, ping.packets_received)
    is distinct from (raw.source_packets_sent, raw.source_packets_received)
