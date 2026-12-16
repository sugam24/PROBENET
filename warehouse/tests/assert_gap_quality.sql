select gap_id
from {{ ref('rpt_collection_gaps') }}
where (stop_utc is not null and stop_utc <= start_utc)
   or recovered_observations < 0
   or checked_chunks < 0
   or total_chunks < checked_chunks
   or (
       reconciliation_status = 'source_checked'
       and (
           checked_at is null or recovered_observations is null or checked_chunks is null
           or total_chunks is null or total_chunks = 0 or checked_chunks <> total_chunks
       )
   )
