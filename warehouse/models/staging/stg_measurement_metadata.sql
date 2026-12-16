select measurement_id, target, measurement_type, interval_seconds, status, is_public, metadata_updated_at
from {{ source('operational', 'dim_measurement') }}
