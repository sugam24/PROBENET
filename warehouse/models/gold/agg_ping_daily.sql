{{ config(materialized='table', indexes=[{'columns': ['measurement_id', 'day_utc'], 'unique': true}]) }}

{{ aggregate_ping("(event_time at time zone 'UTC')::date", "day_utc") }}
