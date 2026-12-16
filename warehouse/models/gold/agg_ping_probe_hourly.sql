{{ config(materialized='table', indexes=[{'columns': ['measurement_id', 'probe_id', 'hour_utc'], 'unique': true}]) }}

{{ aggregate_ping("date_trunc('hour', event_time at time zone 'UTC')", "hour_utc", by_probe=true) }}
