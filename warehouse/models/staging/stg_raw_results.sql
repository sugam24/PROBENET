with typed as (
    select
        id as raw_result_id,
        measurement_id,
        probe_id,
        event_time,
        received_at,
        persisted_at,
        payload,
        payload_hash,
        backfill_attempt_id,
        case when jsonb_typeof(payload -> 'sent') = 'number'
            then (payload ->> 'sent')::numeric end as source_packets_sent,
        case when jsonb_typeof(payload -> 'rcvd') = 'number'
            then (payload ->> 'rcvd')::numeric end as source_packets_received
    from {{ source('operational', 'raw_results') }}
)

select
    raw_result_id,
    measurement_id,
    probe_id,
    event_time,
    received_at,
    persisted_at,
    payload_hash,
    backfill_attempt_id,
    source_packets_sent,
    source_packets_received,
    case when backfill_attempt_id is null then 'live' else 'backfill' end as ingestion_source,
    case
        when jsonb_typeof(payload) is distinct from 'object'
            or payload ->> 'type' is distinct from 'ping'
            or jsonb_typeof(payload -> 'msm_id') is distinct from 'number'
            or jsonb_typeof(payload -> 'prb_id') is distinct from 'number'
            or jsonb_typeof(payload -> 'timestamp') is distinct from 'number'
            or source_packets_sent is null
            or source_packets_received is null
            or source_packets_received < 0
            or source_packets_received > source_packets_sent
            or source_packets_sent <> trunc(source_packets_sent)
            or source_packets_received <> trunc(source_packets_received)
            or jsonb_typeof(payload -> 'result') is distinct from 'array'
            or payload ->> 'msm_id' is distinct from measurement_id::text
            or payload ->> 'prb_id' is distinct from probe_id::text
            or payload ->> 'timestamp' is distinct from trunc(extract(epoch from event_time))::text
            then 'invalid_payload'
        else 'valid_ping'
    end as payload_status
from typed
