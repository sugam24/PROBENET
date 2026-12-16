{% macro aggregate_ping(bucket, bucket_column, by_probe=false) %}
    select
        measurement_id,
        {% if by_probe %}probe_id,{% endif %}
        {{ bucket }} as {{ bucket_column }},
        count(*) as observation_count,
        count(average_rtt_ms) as observations_with_rtt,
        count(distinct probe_id) as unique_probes,
        sum(packets_sent) as total_packets_sent,
        sum(packets_received) as total_packets_received,
        sum(packets_sent - packets_received) as total_packets_lost,
        round(avg(average_rtt_ms)::numeric, 2) as average_rtt_ms,
        round(sum(packets_sent - packets_received)::numeric / nullif(sum(packets_sent), 0), 4)
            as packet_loss_ratio
    from {{ ref('fct_ping') }}
    group by measurement_id, {% if by_probe %}probe_id, {% endif %}{{ bucket_column }}
{% endmacro %}
