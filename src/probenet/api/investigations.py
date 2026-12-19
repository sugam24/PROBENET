"""Read-only investigation queries over canonical ping facts."""

GEOGRAPHY = """
    SELECT COALESCE(p.country_code, 'Unknown') AS country,
        count(*) AS observations, count(DISTINCT f.probe_id) AS probes,
        count(f.average_rtt_ms) AS rtt_samples,
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY f.average_rtt_ms))::numeric, 2)
            AS median_observation_rtt_ms,
        sum(f.packets_sent) AS packets_sent,
        sum(f.packets_sent - f.packets_received) AS packets_lost
    FROM fact_ping f LEFT JOIN dim_probe p ON p.probe_id = f.probe_id
    WHERE f.measurement_id = :measurement_id AND f.event_time >= :start AND f.event_time < :stop
        AND (CAST(:probe_id AS integer) IS NULL OR f.probe_id = :probe_id)
    GROUP BY 1
    ORDER BY observations DESC, country
"""

PROBES = """
    WITH observations AS (
        SELECT f.*, lag(event_time) OVER (PARTITION BY probe_id ORDER BY event_time) AS previous
        FROM fact_ping f
        WHERE measurement_id = :measurement_id AND event_time >= :start AND event_time < :stop
            AND (CAST(:probe_id AS integer) IS NULL OR probe_id = :probe_id)
    )
    SELECT o.probe_id, count(*) AS observations, count(average_rtt_ms) AS rtt_samples,
        round((percentile_cont(0.5) WITHIN GROUP (ORDER BY average_rtt_ms))::numeric, 2)
            AS median_observation_rtt_ms,
        sum(packets_sent) AS packets_sent,
        sum(packets_sent - packets_received) AS packets_lost,
        CASE WHEN m.interval_seconds IS NOT NULL THEN count(*) FILTER (
            WHERE event_time - previous > m.interval_seconds * interval '2 seconds'
        ) END AS suspected_internal_gaps,
        max(extract(epoch FROM event_time - previous)) AS longest_internal_gap_seconds
    FROM observations o JOIN dim_measurement m USING (measurement_id)
    GROUP BY o.probe_id, m.interval_seconds
    ORDER BY observations DESC, o.probe_id LIMIT 100
"""

BASELINE_DAYS = 28
BASELINE_MIN_RTT = 10
MIN_CURRENT_RTT = 3
MIN_BASELINE_PACKETS = 30
MIN_CURRENT_PACKETS = 9

INCIDENTS = """
    WITH baseline AS (
        SELECT probe_id, count(average_rtt_ms) AS baseline_rtt_samples,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY average_rtt_ms) AS baseline_rtt_ms,
            sum(packets_sent) AS baseline_packets,
            sum(packets_sent - packets_received) AS baseline_packets_lost,
            sum(packets_sent - packets_received)::numeric / nullif(sum(packets_sent), 0) AS baseline_loss
        FROM fact_ping
        WHERE measurement_id = :measurement_id AND event_time >= :baseline_start AND event_time < :start
            AND (CAST(:probe_id AS integer) IS NULL OR probe_id = :probe_id)
        GROUP BY probe_id
    ), hourly AS (
        SELECT probe_id, date_trunc('hour', event_time, 'UTC') AS hour_utc,
            count(*) AS observations, count(average_rtt_ms) AS rtt_samples,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY average_rtt_ms) AS rtt_ms,
            sum(packets_sent) AS packets_sent,
            sum(packets_sent - packets_received) AS packets_lost,
            sum(packets_sent - packets_received)::numeric / nullif(sum(packets_sent), 0) AS loss_ratio
        FROM fact_ping
        WHERE measurement_id = :measurement_id AND event_time >= :start AND event_time < :stop
            AND (CAST(:probe_id AS integer) IS NULL OR probe_id = :probe_id)
        GROUP BY probe_id, hour_utc
    ), signals AS (
        SELECT h.*, b.baseline_rtt_samples, b.baseline_rtt_ms,
            b.baseline_packets, b.baseline_packets_lost, b.baseline_loss,
            coalesce(b.baseline_rtt_samples >= :baseline_rtt AND h.rtt_samples >= :current_rtt, false)
                AS rtt_eligible,
            coalesce(b.baseline_packets >= :baseline_packets AND h.packets_sent >= :current_packets, false)
                AS loss_eligible
        FROM hourly h LEFT JOIN baseline b USING (probe_id)
    ), flags AS (
        SELECT *, rtt_eligible AND rtt_ms >= greatest(2 * baseline_rtt_ms, baseline_rtt_ms + 20) AS rtt_flag,
            -- Compare fractions exactly at the ten-percentage-point boundary.
            loss_eligible AND 10 * packets_lost::numeric * baseline_packets >=
                packets_sent::numeric * (10 * baseline_packets_lost::numeric + baseline_packets) AS loss_flag
        FROM signals
    ), cohorts AS (
        SELECT hour_utc, count(*) AS observed_probes,
            count(*) FILTER (WHERE rtt_eligible) AS rtt_eligible_probes,
            count(*) FILTER (WHERE loss_eligible) AS loss_eligible_probes,
            count(*) FILTER (WHERE rtt_flag) AS rtt_flagged_probes,
            count(*) FILTER (WHERE loss_flag) AS loss_flagged_probes
        FROM flags GROUP BY hour_utc
    ), evidence AS (
        SELECT *, row_number() OVER (PARTITION BY hour_utc ORDER BY probe_id) AS position
        FROM flags WHERE rtt_flag OR loss_flag
    )
    SELECT c.*, coalesce(jsonb_agg(to_jsonb(e) - 'hour_utc' - 'position' ORDER BY e.probe_id)
            FILTER (WHERE e.probe_id IS NOT NULL), '[]'::jsonb) AS probe_evidence
    FROM cohorts c LEFT JOIN evidence e ON e.hour_utc = c.hour_utc AND e.position <= 20
    GROUP BY c.hour_utc, c.observed_probes, c.rtt_eligible_probes, c.loss_eligible_probes,
        c.rtt_flagged_probes, c.loss_flagged_probes
    ORDER BY c.hour_utc DESC
"""
