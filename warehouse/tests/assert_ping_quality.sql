select ping_id
from {{ ref('fct_ping') }}
where packets_sent < 0
   or packets_received < 0
   or packets_received > packets_sent
   or (packets_received = 0 and average_rtt_ms is not null)
   or average_rtt_ms < 0
   or average_rtt_ms >= 'Infinity'::double precision
   or (packets_sent = 0 and packet_loss_ratio is not null)
   or (
       packets_sent > 0 and (
           packet_loss_ratio is null
           or packet_loss_ratio not between 0 and 1
           or abs(packet_loss_ratio - (packets_sent - packets_received)::double precision
                  / nullif(packets_sent, 0)) > 1e-12
       )
   )
