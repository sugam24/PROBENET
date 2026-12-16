# M4.01 warehouse reporting questions

These reports help a network operator identify changes in latency or packet loss, see which probes observed them, and judge how much collection evidence supports the finding.

| Reporting question | Operator decision | Grain | Expected output |
| --- | --- | --- | --- |
| **1. When did latency or packet loss change for a measurement?** | Locate the period worth investigating for a selected measurement. | One row per measurement per UTC hour or per UTC day, depending on the report. | Mean observation RTT, packet-weighted loss, observation count, valid RTT count, distinct contributing probes, and sent and lost packet totals. |
| **2. Was the change widespread among participating probes or concentrated in a few?** | Compare probes within the same measurement and time window to see how broadly the change was observed. | One row per measurement, probe, and UTC hour. | Observation count, valid RTT count, mean observation RTT, packets sent and lost, and packet-weighted loss for each probe. |
| **3. Could a collection gap explain the apparent change?** | Check whether the period overlaps a suspected collection gap and see how much historical data was recovered. | One row per recorded gap for a measurement. | Gap ID, start and end times, trigger, reconciliation status, recovered canonical observation count, and remaining uncertainty. |

## How to interpret the outputs

- **Latency and loss** use canonical ping observations grouped by event time. Mean RTT weights each observation with a valid RTT equally. A no-reply observation still contributes to packet totals and observation counts. Packet-weighted loss is total packets lost divided by total packets sent, with a null result when no packets were sent. The existing hourly query provides a reference for these definitions. [Hourly reference SQL](../sql/analytics/hourly_ping_metrics.sql)
- **Probe participation** counts distinct probes observed in each reporting window. A probe that contributes to several hours counts once in the daily report. Per-probe comparisons describe the participating probes for the selected measurement and window.
- **Collection gaps** carry their reconciliation status and source uncertainty. A `source_checked` gap summarizes the REST observations that were checked. The source can still have late or unavailable observations, and absence of data in a window does not establish packet loss. [M3 acceptance and status definitions](m3_acceptance.md)
