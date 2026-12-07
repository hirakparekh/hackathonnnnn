# Exploratory Data Analysis: Log Datasets

Analysis date: 2026-12-07  
Scope: every dataset archive in the workspace plus the three standalone OpenStack logs. All logs were read from the archives as streams; no source files were extracted or changed.

## Inventory

| Dataset | Records (log lines) | Approx. uncompressed data | Format / notable structure |
|---|---:|---:|---|
| Android_v1 | 1,555,005 | 192.3 MB | Android logcat-style records; timestamp, PID/TID, priority, tag and message |
| Apache | 56,482 | 5.1 MB | Apache error log; bracketed timestamp and severity |
| BGL | 4,747,963 | 743.2 MB | BlueGene/L records; first field is alert label (`-` means normal) |
| Hadoop | 394,310 | 48.6 MB | 978 container log files across 55 labeled applications |
| HealthApp | 253,395 | 23.5 MB | Pipe-delimited app events: timestamp, component, ID and message |
| HPC | 433,490 | 33.6 MB | Space-delimited HPC system events; epoch-like time and subsystem/message fields |
| Linux | 25,567 | 2.3 MB | Syslog/kernel messages; month/day/time, host, process and message |
| Mac | 117,283 | 16.9 MB | macOS system log records; timestamp, host, process and message |
| Proxifier | 21,329 | 2.5 MB | Proxy connection events; date/time and application/endpoint/action fields |
| SSH | 655,147 | 73.4 MB | SSH authentication/security events; syslog-style timestamps and sshd messages |
| Zookeeper | 74,380 | 10.4 MB | Timestamp, severity, thread/source and message |
| OpenStack | 207,820 | 57.5 MB | Three Nova logs: abnormal (18,434), normal1 (52,312), normal2 (137,074); timestamp, process, severity, request context and message |

Across these logs there are **8,542,171 records** and approximately **1.21 GB uncompressed**. The record total uses physical log lines; Hadoop's 12 blank lines in some container files are included.

## Dataset findings

- **Android_v1:** 1.56M records, with common priorities including WARN, NOTICE, ERROR and INFO. Strongly repetitive component/tag messages make it suitable for event-template mining. Timestamps contain time-of-day but no date in the observed line format.
- **Apache:** 75.5% of records contain `[error]` (42,625); 13,755 are `[notice]`. That high error share is a property of this collected sample and should not be interpreted as a production incident rate.
- **BGL:** 4,399,503 normal and 348,460 alert records: **7.34% alert**. The alert marker is available directly in the first column. The class imbalance should be respected in any predictive split and metric choice.
- **Hadoop:** labels map 55 jobs to Normal (11), Machine down (28), Network disconnection (7), and Disk full (9). The 978 files contain 394,310 lines. By job class, lines are Normal 25,425; Machine down 102,960; Network disconnection 237,979; Disk full 27,946. Network disconnection contributes about 60.4% of all lines, so line-level modeling will be strongly size-weighted. Split by application/job before modeling to prevent container-level leakage.
- **HealthApp:** 253k records are highly repetitive sensor/activity messages (`Step_LSC`, `Step_ExtSDM`, `Step_SPUtils` among frequent components). Parse on `|` into four fields, but preserve delimiters that may appear in the message field. No explicit anomaly label is evident in the inspected data.
- **HPC:** 433k records; prominent message themes include node, interconnect and temperature. Severity-like tokens occur in messages (not a uniformly structured severity column), so severity counts from simple keyword matching are not reliable labels.
- **Linux:** 25.6k syslog/kernel lines, with common themes around kernel, memory and process events. Timestamps omit the year and timezone; order and relative time are safer than absolute-time comparisons.
- **Mac:** 117k system events, largely kernel/network/power-related. The sample contains records spanning July 1–7 by its timestamp text; year and timezone are absent.
- **Proxifier:** 21.3k connection events; repeated proxy endpoint and close/byte-count messages dominate. Date strings use `MM.DD`, without year. Repeated records are expected and may reflect repeated sessions, not necessarily duplicates to remove.
- **SSH:** 655k security records, with common themes including sshd, authentication failures, invalid users and connection closures. It is a strong candidate for event and source-IP aggregations, but IPs/usernames should be treated as high-cardinality and potentially sensitive fields.
- **Zookeeper:** 74.4k entries; INFO/WARN/ERROR are explicit. WARN is frequent in this sample (48,507 keyword matches), with recurring quorum connection/worker messages. Validate severity parsing against the full format before treating counts as incident labels.
- **OpenStack:** 207.8k records split into files named abnormal, normal1 and normal2. The “normal” files still contain WARNING, ERROR and CRITICAL entries, so file membership is the dataset label and severity is a feature, not a substitute label. Logs include API status/latency details and request/instance identifiers; those IDs can leak across train/test splits unless grouped.

## Data quality and modeling notes

1. These are **heterogeneous log corpora**, not ordinary rectangular tables. Parse each source format separately, retaining the raw message and source file/line for traceability.
2. The benchmark labels differ: BGL has record-level alert labels, Hadoop has job-level labels, and OpenStack has file-level normal/abnormal grouping. Most other corpora have no explicit labels in the provided files. Avoid inventing ground truth from words such as `ERROR`.
3. Time coverage is incomplete or ambiguous for Android, Linux, Mac, Proxifier and SSH because timestamps omit year and/or timezone. Some time-like strings in different files do not necessarily share a clock or chronology.
4. Use group-aware train/validation/test splits: by application for Hadoop, by source file/trace for OpenStack, and by time window where meaningful. Random line splits can leak near-identical templates and IDs.
5. Template counts and severity summaries are only useful after format-specific parsing. The initial scan used token matching to locate candidate severity fields; messages themselves can contain severity words, so treat those tallies as exploratory only.

## Suggested next steps

- Build a normalized event table with `dataset`, `source_file`, `timestamp`, `component`, `severity`, `label`, `message`, and raw line, allowing nulls where a field is unavailable.
- Parse Hadoop application IDs against `abnormal_label.txt`; retain the job label on every container record and compare both job-level and line-level views.
- For BGL, report precision/recall and PR-AUC alongside accuracy. For Hadoop/OpenStack, use grouped evaluation and report per-class performance.
- Explore template frequencies, time-binned rates, rare-event patterns and key aggregations (component, process, host, endpoint) separately per corpus.
