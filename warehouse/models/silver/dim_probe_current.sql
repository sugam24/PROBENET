with probe_ids as (
    select probe_id from {{ ref('stg_probe_metadata') }}
    union
    select probe_id from {{ ref('stg_ping_observations') }}
)

select
    ids.probe_id,
    metadata.country_code,
    metadata.asn_v4,
    metadata.status,
    metadata.metadata_updated_at,
    metadata.probe_id is not null as metadata_known
from probe_ids as ids
left join {{ ref('stg_probe_metadata') }} as metadata using (probe_id)
