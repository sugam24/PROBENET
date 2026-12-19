"""Investigation and operational views for the Streamlit dashboard."""

from datetime import datetime, time, timedelta, timezone

import pandas as pd
import streamlit as st


def render_investigations(fetch_data, measurement_id, selected_filters, latest_event_time):
    st.subheader("Investigation")
    if not st.checkbox("Show geography, probe details and incident evidence"):
        return

    filters = dict(selected_filters)
    if "start" not in filters:
        latest = datetime.fromisoformat(latest_event_time).astimezone(timezone.utc)
        stop = latest.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        filters.update(start=(stop - timedelta(days=1)).isoformat(), stop=stop.isoformat())
    st.caption(
        f"Measurement {measurement_id} · {filters['start']} to {filters['stop']} (end exclusive)"
    )
    prefix = f"/measurements/{measurement_id}/investigation"
    geography, probes, incidents = st.tabs(["Geography", "Probe details", "Incident evidence"])

    with geography:
        rows = fetch_data(f"{prefix}/geography", filters)
        st.caption("Country uses current probe metadata. Unknown keeps observations without a country match.")
        st.caption("Counts describe participating probes. Their samples cannot establish national or ISP-wide performance.")
        if rows:
            countries = pd.DataFrame(rows).nlargest(12, "probes")
            st.bar_chart(countries, x="country", y="probes", x_label="Country", y_label="Participating probes")
        show_observations(rows)

    with probes:
        rows = fetch_data(f"{prefix}/probes", filters)
        st.caption("Median RTT uses one mean RTT per observation with a reply. Loss is packets lost divided by packets sent.")
        st.caption("Internal gaps are consecutive observations more than twice the measurement interval apart. Bounds and probes without samples are outside this gap count.")
        show_observations(rows)

    with incidents:
        baseline_stop = datetime.fromisoformat(filters["start"])
        baseline_start = baseline_stop - timedelta(days=28)
        st.caption(
            f"Baseline (UTC) {baseline_start:%Y-%m-%d %H:%M} to {baseline_stop:%Y-%m-%d %H:%M}, "
            "using the same measurement and probe. "
            "RTT needs 10 baseline and 3 current samples. Loss needs 30 baseline and 9 current packets."
        )
        st.caption(
            "RTT flags require at least twice the baseline median and a 20 ms increase. "
            "Loss flags require an increase of 10 percentage points."
        )
        rows = fetch_data(f"{prefix}/incidents", filters)
        flags = [row for row in rows if row["rtt_flagged_probes"] or row["loss_flagged_probes"]]
        if not flags:
            st.info("No rule flagged this window. Check the eligible probe counts for sample coverage.")
        if rows:
            st.dataframe(
                [{key: value for key, value in row.items() if key != "probe_evidence"} for row in rows],
                hide_index=True,
            )
        for row in flags:
            with st.expander(row["hour_utc"]):
                st.caption("Within this measurement, multiple probe IDs can corroborate a signal. They may share a network or path. Shared cause and geographic impact remain unknown.")
                st.caption("Up to 20 flagged probe records are shown for this hour.")
                st.dataframe(row["probe_evidence"], hide_index=True)


def show_observations(rows):
    if not rows:
        st.info("No matching observations.")
        return
    table = pd.DataFrame(rows)
    table["packet_loss_percent"] = [
        100 * row["packets_lost"] / row["packets_sent"] if row["packets_sent"] else None
        for row in rows
    ]
    st.dataframe(table, hide_index=True)


def render_pipeline_health(fetch_data):
    st.subheader("Pipeline Health")
    now = datetime.now(timezone.utc)
    default = (now - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    with st.form("archive_coverage"):
        measurement = st.number_input("Archive measurement ID", min_value=1, max_value=2**31 - 1, value=1001)
        day = st.date_input("Archive date (UTC)", value=default.date(), max_value=now.date())
        hour = st.number_input("Archive hour (UTC)", min_value=0, max_value=23, value=default.hour)
        st.form_submit_button("Check pipeline")
    start = datetime.combine(day, time(hour=hour), timezone.utc)
    params = {"measurement_id": measurement}
    if start + timedelta(hours=1) > now:
        st.info("Choose a completed UTC hour. Showing the latest completed hour for now.")
    else:
        params["archive_start"] = start.isoformat()
    data = fetch_data("/pipeline-health", params)
    pg, kafka, archive = data["postgres"], data["kafka"], data["archive"]
    columns = st.columns(4)
    columns[0].metric("PostgreSQL", pg["status"].replace("_", " ").title())
    columns[1].metric("Kafka consumer lag", kafka["lag"] if kafka["lag"] is not None else "Unavailable")
    columns[2].metric("ClickHouse", data["clickhouse"]["status"].replace("_", " ").title())
    columns[3].metric("Parquet archive", archive["status"].replace("_", " ").title())
    if kafka["status"] == "offset_out_of_range":
        st.warning("A saved Kafka offset is outside the retained log.")
    elif kafka["status"] == "history_expired":
        st.warning("This Kafka group has no saved offset, and earlier records have expired.")
    if archive["status"] in {"count_mismatch", "data_mismatch"}:
        st.warning("The archive differs from the current canonical interval.")
    if pg["ingestion"] is not None:
        st.caption("Canonical inserts in the last hour. Delay is from source receipt to the PostgreSQL write timestamp. Counts exclude reruns that add no facts.")
        st.dataframe([pg["ingestion"].get(source, {"source": source, "observations": 0})
                      for source in ("live", "backfill")], hide_index=True)
        if pg["recent_backfill_attempts"]:
            st.caption(f"Recent backfill attempts for measurement {measurement}")
            st.dataframe(pg["recent_backfill_attempts"], hide_index=True)
    st.caption(f"Archive interval {archive['start']} to {archive['stop']}")
    st.table({"Canonical observations": [archive["canonical_observations"]],
              "Archived observations": [archive["archived_observations"]]})
