{{ config(
    materialized='table',
    indexes=[
        {'columns': ['measurement_id', 'probe_id', 'event_time'], 'unique': true}
    ]
) }}

select
    ping.ping_id,
    ping.raw_result_id,
    ping.measurement_id,
    ping.probe_id,
    ping.event_time,
    ping.received_at,
    raw.persisted_at,
    raw.ingestion_source,
    raw.backfill_attempt_id,
    ping.address_family,
    ping.packets_sent,
    ping.packets_received,
    ping.packet_loss_ratio,
    ping.average_rtt_ms,
    ping.minimum_rtt_ms,
    ping.maximum_rtt_ms,
    ping.rtt_status
from {{ ref('stg_ping_observations') }} as ping
join {{ ref('stg_raw_results') }} as raw using (raw_result_id)
