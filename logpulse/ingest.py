"""Ingest Loghub-style log datasets into one unified event table.

    python -m logpulse.ingest E:/hackathon --out E:/hackathon/out [--csv] [--only BGL,Hadoop] [--limit 10000]

Reads .log files directly from folders, .zip and .tar(.gz) archives (nothing is extracted),
parses each with its dataset's rules from formats.py, attaches ground-truth labels where
the dataset has them, and writes out/events/<Dataset>.parquet (+ .csv with --csv).
"""
import argparse
import re
import tarfile
import time
import zipfile
from collections import defaultdict
from pathlib import Path, PurePosixPath

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .formats import DATASETS, KEYWORD_LEVELS, LEVEL_MAP, detect_dataset, load_labels

SCHEMA = pa.schema([
    ("dataset", pa.string()),
    ("source_file", pa.string()),
    ("line_no", pa.int64()),
    ("timestamp", pa.timestamp("ns")),
    ("ts_year_assumed", pa.bool_()),
    ("host", pa.string()),
    ("service", pa.string()),
    ("component", pa.string()),
    ("pid", pa.string()),
    ("level", pa.string()),         # DEBUG / INFO / WARN / ERROR / FATAL
    ("level_source", pa.string()),  # 'field' (from the log) or 'keyword' (inferred from message)
    ("message", pa.string()),       # the raw line when parsed=False
    ("entity_id", pa.string()),     # block / instance / application / node the line is about
    ("label", pa.int8()),           # 1 anomaly, 0 normal, null = dataset has no ground truth
    ("label_detail", pa.string()),
    ("status_code", pa.int32()),
    ("latency_s", pa.float64()),
    ("parsed", pa.bool_()),
])

LABEL_FILE = re.compile(r"(anomaly|abnormal)_labels?\.(txt|csv)$", re.I)
LABEL_FILE_DATASETS = {"HDFS", "Hadoop", "OpenStack"}
CHUNK = 500_000


def iter_files(root, skip, want_archive=lambda p: True):
    """Yield (path, member, binary file) for every file under root, looking inside archives."""
    for path in sorted(p for p in Path(root).rglob("*") if p.is_file()):
        if skip in path.parents or not want_archive(path):
            continue
        low = path.name.lower()
        if low.endswith(".zip"):
            with zipfile.ZipFile(path) as z:
                for m in z.infolist():
                    if not m.is_dir():
                        with z.open(m) as f:
                            yield path, m.filename, f
        elif low.endswith((".tar.gz", ".tgz", ".tar")):
            with tarfile.open(path, "r|*") as t:  # stream mode: one sequential pass
                for m in t:
                    if m.isfile():
                        yield path, m.name, t.extractfile(m)
        else:
            with open(path, "rb") as f:
                yield path, path.name, f


def _fill_time(ts, state, rollover):
    """Forward-fill timestamps (continuation lines) and, for year-less logs, add a year
    whenever time jumps back by more than ~6 months (e.g. SSH's Dec -> Jan)."""
    ts = ts.copy()
    if rollover:
        ref = ts.ffill().fillna(state.get("last_raw", pd.NaT))
        prev = ref.shift(1)
        if len(prev):
            prev.iloc[0] = state.get("last_raw", pd.NaT)
        years = ((ref - prev) < -pd.Timedelta(days=180)).cumsum() + state.get("years", 0)
        if ref.notna().any():
            state["last_raw"] = ref.dropna().iloc[-1]
        if len(years):
            state["years"] = int(years.iloc[-1])
        for k in years[years > 0].unique():
            ts[years == k] = ts[years == k] + pd.DateOffset(years=int(k))
    ts = ts.ffill().fillna(state.get("last", pd.NaT))
    if ts.notna().any():
        state["last"] = ts.dropna().iloc[-1]
    return ts


def parse_chunk(lines, first_line_no, dataset, source_file, labels, state):
    cfg = DATASETS[dataset if dataset in DATASETS else "_generic"]
    raw = pd.Series(lines, dtype=object)
    line_no = pd.Series(range(first_line_no, first_line_no + len(lines)))
    keep = raw.str.strip().str.len() > 0
    raw, line_no = raw[keep], line_no[keep]

    f = raw.str.extract(cfg["regex"])
    parsed = f["message"].notna()
    none = pd.Series(None, index=f.index, dtype=object)

    def col(name):
        return f[name] if name in f else none

    message = f["message"].where(parsed, raw)

    level = col("level").str.upper().map(lambda v: LEVEL_MAP.get(v, v)).astype(object)
    level_source = pd.Series("field", index=f.index, dtype=object).where(level.notna())
    need = parsed & level.isna()
    if need.any():
        msg = message[need]
        inferred = pd.Series("INFO", index=msg.index, dtype=object)
        for name, pat in reversed(KEYWORD_LEVELS):  # most severe match wins
            inferred[msg.str.contains(pat, case=False, regex=True, na=False)] = name
        level[need] = inferred
        level_source[need] = "keyword"

    service = none
    if "service_from" in cfg:
        field, pat = cfg["service_from"]
        service = f[field].str.extract(pat)[0]

    entity = none
    if "entity_from_message" in cfg:
        entity = message.str.extract(cfg["entity_from_message"])[0]
    elif "entity_from_field" in cfg:
        entity = col(cfg["entity_from_field"])
    elif "entity_from_path" in cfg:
        m = re.search(cfg["entity_from_path"], source_file)
        entity = pd.Series(m.group(1) if m else None, index=f.index, dtype=object)

    label = pd.Series(pd.NA, index=f.index, dtype="Int8")
    detail = none
    if cfg["has_label"]:  # BGL / Thunderbird: first column, '-' = normal
        lab = col("label")
        label = (lab != "-").astype("Int8").where(parsed, pd.NA)
        detail = lab.where(lab != "-")
    elif labels:
        detail = entity.map(labels)
        if dataset == "OpenStack":  # label file lists only the anomalous instances
            label = detail.notna().astype("Int8")
        else:
            label = (detail != "Normal").astype("Int8").where(detail.notna(), pd.NA)

    extras = {}
    for name in ("status_code", "latency_s"):
        pat = cfg.get("extras", {}).get(name)
        extras[name] = pd.to_numeric(message.str.extract(pat)[0]) if pat else pd.Series(float("nan"), index=f.index)

    return pd.DataFrame({
        "dataset": dataset,
        "source_file": source_file,
        "line_no": line_no,
        "timestamp": _fill_time(cfg["ts"](f), state, cfg["year_assumed"]),
        "ts_year_assumed": cfg["year_assumed"],
        "host": col("host"),
        "service": service,
        "component": col("component").str.strip(),
        "pid": col("pid"),
        "level": level.where(parsed),
        "level_source": level_source.where(parsed),
        "message": message,
        "entity_id": entity,
        "label": label,
        "label_detail": detail,
        "status_code": extras["status_code"].astype("Int32"),
        "latency_s": extras["latency_s"].astype(float),
        "parsed": parsed,
    })


def read_lines(binary, limit):
    buf, n = [], 0
    for line in binary:  # streamed tar members can't be wrapped in TextIOWrapper (not seekable)
        buf.append(line.decode("utf-8", errors="replace").rstrip("\r\n"))
        n += 1
        if len(buf) == CHUNK:
            yield buf
            buf = []
        if limit and n >= limit:
            break
    if buf:
        yield buf


def run(root, out, only=None, limit=None, csv=False):
    root, out = Path(root).resolve(), Path(out).resolve()
    (out / "events").mkdir(parents=True, exist_ok=True)

    def rel(path, member):
        r = path.relative_to(root).as_posix()
        return r if r.endswith(member) else f"{r}!{member}"

    # Pass 1: label files (only in HDFS / Hadoop / OpenStack archives, so skip the rest).
    labels = defaultdict(dict)
    for path, member, f in iter_files(root, out, lambda p: detect_dataset(p.relative_to(root)) in LABEL_FILE_DATASETS):
        if LABEL_FILE.search(member):
            ds = detect_dataset(f"{path.relative_to(root)}/{member}")
            labels[ds].update(load_labels(ds, f.read().decode("utf-8", errors="replace")))
    for ds, lab in labels.items():
        print(f"labels  {ds}: {len(lab)} entities")

    # Pass 2: logs.
    writers, stats, seen = {}, defaultdict(lambda: defaultdict(int)), set()
    for path, member, f in iter_files(root, out):
        if not member.lower().endswith(".log"):
            continue
        source = rel(path, member)
        # unknown formats are named after the file; keep only safe chars so the name can't escape out/
        dataset = (detect_dataset(f"{path.relative_to(root)}/{member}")
                   or re.sub(r"[^A-Za-z0-9_-]", "_", PurePosixPath(member.replace("\\", "/")).stem))
        key = (dataset, PurePosixPath(member).name)
        if (only and dataset not in only) or key in seen:  # same file loose and inside an archive
            continue
        seen.add(key)
        t0, n, state = time.time(), 1, {}
        for lines in read_lines(f, limit):
            df = parse_chunk(lines, n, dataset, source, labels.get(dataset), state)
            n += len(lines)
            if dataset not in writers:
                writers[dataset] = pq.ParquetWriter(out / "events" / f"{dataset}.parquet", SCHEMA)
                if csv:
                    (out / "events" / f"{dataset}.csv").unlink(missing_ok=True)
            writers[dataset].write_table(pa.Table.from_pandas(df, schema=SCHEMA, preserve_index=False))
            if csv:
                df.to_csv(out / "events" / f"{dataset}.csv", mode="a", index=False,
                          header=not (out / "events" / f"{dataset}.csv").exists())
            s = stats[dataset]
            s["rows"] += len(df)
            s["parsed"] += int(df["parsed"].sum())
            s["with_timestamp"] += int(df["timestamp"].notna().sum())
            s["labelled"] += int(df["label"].notna().sum())
            s["anomalous"] += int((df["label"] == 1).sum())
            lo, hi = df["timestamp"].min(), df["timestamp"].max()
            if pd.notna(lo):
                s["ts_min"] = min(s.get("ts_min", lo), lo)
                s["ts_max"] = max(s.get("ts_max", hi), hi)
        stats[dataset]["files"] += 1
        if n > 50_000:  # skip the per-file line for many-small-file datasets (Hadoop, Spark)
            print(f"parsed  {dataset:<12} {n - 1:>10,} lines  {time.time() - t0:6.1f}s  {source}")

    for w in writers.values():
        w.close()

    summary = pd.DataFrame.from_dict(stats, orient="index").sort_index()
    summary["parse_rate"] = (summary["parsed"] / summary["rows"]).round(4)
    summary.index.name = "dataset"
    summary.to_csv(out / "ingest_summary.csv")
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(summary)
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("root", help="folder holding the datasets (archives or extracted)")
    ap.add_argument("--out", default="out")
    ap.add_argument("--only", help="comma-separated dataset names, e.g. BGL,OpenStack")
    ap.add_argument("--limit", type=int, help="max lines per file (for quick tests)")
    ap.add_argument("--csv", action="store_true", help="also write CSV next to the Parquet")
    a = ap.parse_args()
    run(a.root, a.out, set(a.only.split(",")) if a.only else None, a.limit, a.csv)


if __name__ == "__main__":
    main()
