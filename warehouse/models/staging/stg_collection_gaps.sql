select
    id as gap_id,
    measurement_id,
    start_utc,
    stop_utc,
    reason,
    checked_at,
    case when stop_utc is null then 'open'
         else coalesce(report ->> 'status', 'unresolved')
    end as reconciliation_status,
    (report ->> 'recovered_observations')::bigint as recovered_observations,
    (report ->> 'checked_chunks')::bigint as checked_chunks,
    (report ->> 'total_chunks')::bigint as total_chunks,
    report ->> 'last_error' as last_error,
    report -> 'notes' as notes,
    coalesce(report ->> 'source_completeness', 'unknown') as source_completeness
from {{ source('operational', 'collection_gaps') }}
