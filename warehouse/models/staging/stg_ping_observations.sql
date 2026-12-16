select
    id as ping_id,
    raw_result_id,
    measurement_id,
    probe_id,
    event_time,
    received_at,
    address_family,
    packets_sent,
    packets_received,
    packet_loss_ratio,
    average_rtt_ms,
    minimum_rtt_ms,
    maximum_rtt_ms,
    case
        when packets_sent = 0 then 'no_packets_sent'
        when packets_received = 0 then 'no_reply'
        when average_rtt_ms is null then 'missing_rtt'
        else 'measured'
    end as rtt_status
from {{ source('operational', 'fact_ping') }}
