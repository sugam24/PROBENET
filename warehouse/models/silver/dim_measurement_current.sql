with measurement_ids as (
    select measurement_id from {{ ref('stg_measurement_metadata') }}
    union
    select measurement_id from {{ ref('stg_ping_observations') }}
    union
    select measurement_id from {{ ref('stg_collection_gaps') }}
)

select
    ids.measurement_id,
    metadata.target,
    metadata.measurement_type,
    metadata.interval_seconds,
    metadata.status,
    metadata.is_public,
    metadata.metadata_updated_at,
    metadata.measurement_id is not null as metadata_known
from measurement_ids as ids
left join {{ ref('stg_measurement_metadata') }} as metadata using (measurement_id)
