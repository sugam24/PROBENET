# M6.01 PostgreSQL baseline and migration plan

## Baseline measured on 2026-12-18

PostgreSQL 17.12 held **3,422 canonical pings**, with **2,542** for measurement 1001. PostgreSQL reported total relation sizes of 827,392 bytes for `fact_ping` and 3,342,336 bytes for `raw_results`, including indexes and associated storage. The earlier M2 live acceptance run sustained **173.7 processed pings per second** over 182.5 seconds and recorded zero storage errors. [M2 live acceptance](m2_acceptance.md)

The local FastAPI application returned successful responses against PostgreSQL with only the storage dependency required. Each route was measured in-process with five warm-up requests and 30 sequential timed requests. The timings include database work and FastAPI response handling. They describe this local snapshot.

| Measurement 1001 route | p50 | p95 |
| --- | ---: | ---: |
| `/hourly?limit=24` | 8.32 ms | 13.45 ms |
| `/pings?limit=50` | 3.47 ms | 6.16 ms |
| `/monitoring` | 3.75 ms | 4.96 ms |

Use the following frozen UTC hour to check that migrated analytics preserve the existing counting and weighting rules. The PostgreSQL result contains **2,126 observations** across **2,121 probes**, with **6,367 packets sent**, **155 lost**, **44.03 ms** mean observation RTT, and **2.43%** packet-weighted loss.

```sql
select count(*) as observations,
       count(distinct probe_id) as probes,
       sum(packets_sent) as packets_sent,
       sum(packets_sent - packets_received) as packets_lost,
       round(avg(average_rtt_ms)::numeric, 2) as mean_rtt_ms,
       round(sum(packets_sent - packets_received)::numeric
             / nullif(sum(packets_sent), 0), 4) as packet_loss_ratio
from public.fact_ping
where measurement_id = 1001
  and event_time >= timestamptz '2026-11-01 12:00:00+00'
  and event_time < timestamptz '2026-11-01 13:00:00+00';
```

## Migration order and acceptance gates

1. Keep the existing PostgreSQL collector, API, dbt, and Airflow paths runnable. Add Kafka under a separate Compose profile. Confirm broker health, resource use, and retention before routing live observations to it.
2. Add a versioned event envelope for live and historical observations. Exercise producer acknowledgements and bounded retries. Verify the consumer writes idempotently and commits offsets only after durable writes or quarantine. Prove recovery by crashing it after a database write and before the offset commit.
3. Enable the Kafka-backed collector after those checks pass. Keep the direct PostgreSQL collector path available as the fallback. Stop and drain the active collector before changing modes. Preserve the Kafka topic, offsets, and PostgreSQL volume so buffered events can be reconciled after the switch.
4. Build ClickHouse analytics and bounded Parquet archives with manifests. Compare counts, packet totals, RTT, and loss with PostgreSQL on the same stable interval before switching reads. Exercise archive restoration and retained-message replay. PostgreSQL remains the reference and fallback for reads during comparison.
