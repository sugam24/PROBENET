select
    gap_id, measurement_id, start_utc, stop_utc, reason, checked_at,
    reconciliation_status, recovered_observations, checked_chunks, total_chunks,
    last_error, notes, source_completeness
from {{ ref('stg_collection_gaps') }}
