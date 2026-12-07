# LogPulse — AI-Powered Predictive Incident Intelligence

Step 1: ingestion. Turns any [Loghub](https://github.com/logpai/loghub) dataset (all 16 supported) into one unified event table.

## Setup
```
pip install -r requirements.txt
```
Put the Loghub archives (`BGL.zip`, `SSH.tar.gz`, ...) or extracted folders in one directory. They do not need to be extracted.

## Run
```
python -m logpulse.ingest <datasets_dir> --out out --csv     # all datasets
python -m logpulse.ingest <datasets_dir> --only BGL,OpenStack --limit 10000   # quick test
python -m pytest tests
```
Output: `out/events/<Dataset>.parquet` (+ `.csv`) and `out/ingest_summary.csv`.

## Unified schema
`dataset, source_file, line_no, timestamp, ts_year_assumed, host, service, component, pid, level, level_source, message, entity_id, label, label_detail, status_code, latency_s, parsed`

- `level`: DEBUG/INFO/WARN/ERROR/FATAL. `level_source='keyword'` means it was inferred from the message because the dataset has no level field.
- `label`: 1 anomaly / 0 normal / empty if the dataset has no ground truth (BGL, Thunderbird per line; HDFS per block; Hadoop per job; OpenStack per instance).
- `parsed=False`: continuation lines (e.g. stack traces), kept with the previous line's timestamp.
- `ts_year_assumed=True`: the log has no year (Linux, Mac, SSH, Android, Proxifier), so it is placed in 2000.

New log format: add one entry to `logpulse/formats.py`. Unknown formats fall back to a generic parser.
