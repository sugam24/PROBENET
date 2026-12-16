select probe_id, country_code, asn_v4, status, metadata_updated_at
from {{ source('operational', 'dim_probe') }}
