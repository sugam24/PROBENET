-- Independently recompute from the canonical snapshot used by this dbt build.
with expected as (
    select
        measurement_id,
        date_trunc('hour', event_time at time zone 'UTC') as hour_utc,
        count(*) as observation_count,
        count(average_rtt_ms) as observations_with_rtt,
        count(distinct probe_id) as unique_probes,
        sum(packets_sent) as total_packets_sent,
        sum(packets_received) as total_packets_received,
        sum(packets_sent) - sum(packets_received) as total_packets_lost,
        round(avg(average_rtt_ms)::numeric, 2) as average_rtt_ms,
        round((sum(packets_sent) - sum(packets_received))::numeric / nullif(sum(packets_sent), 0), 4)
            as packet_loss_ratio
    from {{ ref('fct_ping') }}
    group by 1, 2
), actual as (
    select measurement_id, hour_utc, observation_count, observations_with_rtt, unique_probes,
        total_packets_sent, total_packets_received, total_packets_lost, average_rtt_ms, packet_loss_ratio
    from {{ ref('agg_ping_hourly') }}
)
(select * from expected except all select * from actual)
union all
(select * from actual except all select * from expected)
