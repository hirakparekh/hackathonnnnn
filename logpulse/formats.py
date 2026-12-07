"""Per-dataset parsing rules for every Loghub dataset (https://github.com/logpai/loghub).

Each entry turns one raw line into named fields via a regex. Group names that map
straight onto the unified schema: level, component, host, pid, message, label.
Anything else (date/time pieces, epoch, ...) is only used by the `ts` function.
"""
import re

import pandas as pd

# Several logs have no year in their timestamps. We put them on this leap year
# (so Feb 29 parses) and mark the rows with ts_year_assumed=True.
ASSUMED_YEAR = "2000"


def _fmt(fmt, *cols, sep=" "):
    def ts(d):
        s = d[cols[0]]
        for c in cols[1:]:
            s = s + sep + d[c]
        return pd.to_datetime(s, format=fmt, errors="coerce")
    return ts


def _noyear(fmt, *cols):
    def ts(d):
        s = ASSUMED_YEAR
        for c in cols:
            s = s + " " + d[c]
        return pd.to_datetime(s, format="%Y " + fmt, errors="coerce")
    return ts


def _epoch(col):
    return lambda d: pd.to_datetime(pd.to_numeric(d[col], errors="coerce"), unit="s", errors="coerce")


SYSLOG_HEAD = r"^(?P<month>\w{3})\s+(?P<day>\d{1,2}) (?P<time>\d{2}:\d{2}:\d{2}) (?P<host>\S+) "
APP_ID = r"(application_\d+_\d+)"

DATASETS = {
    # ---------------- distributed systems ----------------
    "HDFS": dict(
        regex=r"^(?P<date>\d{6}) (?P<time>\d{6}) (?P<pid>\d+) (?P<level>\w+) (?P<component>[^:]+): (?P<message>.*)$",
        ts=_fmt("%y%m%d%H%M%S", "date", "time", sep=""),
        entity_from_message=r"(blk_-?\d+)",
    ),
    "Hadoop": dict(
        regex=r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}) (?P<level>\w+) \[(?P<thread>[^\]]*)\] (?P<component>[^:]+): (?P<message>.*)$",
        ts=_fmt("%Y-%m-%d %H:%M:%S,%f", "ts"),
        entity_from_path=APP_ID,
    ),
    "Spark": dict(
        regex=r"^(?P<ts>\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) (?P<level>\w+) (?P<component>[^:]+): (?P<message>.*)$",
        ts=_fmt("%y/%m/%d %H:%M:%S", "ts"),
        entity_from_path=APP_ID,
    ),
    "Zookeeper": dict(
        # thread can contain brackets and colons: [QuorumPeer[myid=1]/0:0:...:2181:QuorumPeer@670]
        regex=r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}) - (?P<level>\w+)\s+\[(?P<thread>.*?):(?P<component>[\w$.]+)@\d+\] - (?P<message>.*)$",
        ts=_fmt("%Y-%m-%d %H:%M:%S,%f", "ts"),
    ),
    "OpenStack": dict(
        regex=r"^(?P<logfile>\S+) (?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+) (?P<pid>\d+) (?P<level>\w+) (?P<component>\S+) ?(?:\[(?P<ctx>[^\]]*)\] )?(?P<message>.*)$",
        ts=_fmt("%Y-%m-%d %H:%M:%S.%f", "ts"),
        service_from=("logfile", r"^([A-Za-z-]+)"),  # nova-api.log.2017-... -> nova-api
        entity_from_message=r"\[instance: ([0-9a-f-]{36})\]",
        extras={"status_code": r"status: (\d{3})", "latency_s": r"time: (\d+\.\d+)"},
    ),
    # ---------------- supercomputers ----------------
    "BGL": dict(
        regex=r"^(?P<label>\S+) (?P<epoch>\d+) (?P<date>\S+) (?P<host>\S+) (?P<ts>\S+) (?P<node2>\S+) (?P<type>\S+) (?P<component>\S+) (?P<level>\S+) ?(?P<message>.*)$",
        ts=_fmt("%Y-%m-%d-%H.%M.%S.%f", "ts"),
        entity_from_field="host",
    ),
    "HPC": dict(
        # usually "<node> <component> <state>", but a few lines have 2 or 4 tokens there
        regex=r"^(?P<logid>\d+) (?P<host>\S*) (?:(?P<component>.+?) )?(?P<state>\S+) (?P<epoch>\d{9,10}) (?P<flag>-?\d+) (?P<message>.*)$",
        ts=_epoch("epoch"),
        entity_from_field="host",
    ),
    "Thunderbird": dict(
        regex=r"^(?P<label>\S+) (?P<epoch>\d+) (?P<date>\S+) (?P<host>\S+) (?P<month>\w{3})\s+(?P<day>\d+) (?P<time>[\d:]+) (?P<location>\S+) (?:(?P<component>[^:\[\s]+)(?:\[(?P<pid>\d+)\])?: )?(?P<message>.*)$",
        ts=_epoch("epoch"),
        entity_from_field="host",
    ),
    # ---------------- operating systems ----------------
    "Windows": dict(
        regex=r"^(?P<date>\d{4}-\d{2}-\d{2}) (?P<time>\d{2}:\d{2}:\d{2}), (?P<level>\w+)\s+(?P<component>\S+)\s+(?P<message>.*)$",
        ts=_fmt("%Y-%m-%d %H:%M:%S", "date", "time"),
    ),
    "Linux": dict(
        regex=SYSLOG_HEAD + r"(?:(?P<component>[^:\[]+?)(?:\[(?P<pid>\d+)\])?: )?(?P<message>.*)$",
        ts=_noyear("%b %d %H:%M:%S", "month", "day", "time"),
    ),
    "Mac": dict(
        regex=SYSLOG_HEAD + r"(?:(?P<component>[^\[:]+?)(?:\[(?P<pid>\d+)\])?(?: \([^)]*\))?: )?(?P<message>.*)$",
        ts=_noyear("%b %d %H:%M:%S", "month", "day", "time"),
    ),
    # ---------------- mobile ----------------
    "Android": dict(
        regex=r"^(?P<md>\d{2}-\d{2}) (?P<time>\d{2}:\d{2}:\d{2}\.\d+)\s+(?P<pid>\d+)\s+(?P<tid>\d+) (?P<level>[VDIWEF]) (?P<component>.*?)\s*: (?P<message>.*)$",
        ts=_noyear("%m-%d %H:%M:%S.%f", "md", "time"),
    ),
    "HealthApp": dict(
        # some source lines have a broken date ("201811-0:0:0:190"): parse them, timestamp is forward-filled
        regex=r"^(?P<ts>\d{6,8}-\d{1,2}:\d{1,2}:\d{1,2}:\d{1,3})\|(?P<component>[^|]*)\|(?P<pid>[^|]*)\|(?P<message>.*)$",
        ts=_fmt("%Y%m%d-%H:%M:%S:%f", "ts"),
    ),
    # ---------------- server applications ----------------
    "Apache": dict(
        regex=r"^\[(?P<ts>[^\]]+)\] \[(?P<level>\w+)\] (?:\[client (?P<host>[^\]]+)\] )?(?P<message>.*)$",
        ts=_fmt("%a %b %d %H:%M:%S %Y", "ts"),
    ),
    "OpenSSH": dict(
        regex=SYSLOG_HEAD + r"(?P<component>sshd)\[(?P<pid>\d+)\]: (?P<message>.*)$",
        ts=_noyear("%b %d %H:%M:%S", "month", "day", "time"),
    ),
    # ---------------- standalone software ----------------
    "Proxifier": dict(
        regex=r"^\[(?P<md>\d{2}\.\d{2}) (?P<time>\d{2}:\d{2}:\d{2})\] (?:(?P<component>.+?) - )?(?P<message>.*)$",
        ts=_noyear("%m.%d %H:%M:%S", "md", "time"),
    ),
    # ---------------- anything else ----------------
    "_generic": dict(
        regex=r"^(?:\[?(?P<ts>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?)\]?\s*)?(?P<message>.*)$",
        ts=lambda d: pd.to_datetime(d["ts"].str.replace(",", "."), format="mixed", errors="coerce"),
    ),
}

for _name, _cfg in DATASETS.items():
    _cfg["year_assumed"] = _cfg["ts"].__qualname__.startswith("_noyear")
    _cfg["has_label"] = "(?P<label>" in _cfg["regex"]

# Name tokens (from archive / folder / file names) that identify a dataset.
ALIASES = {name.lower(): name for name in DATASETS if not name.startswith("_")}
ALIASES["ssh"] = "OpenSSH"


def detect_dataset(path):
    """'E:/x/openstack dataset/openstack_normal1.log' -> 'OpenStack'; None if unknown."""
    for token in re.split(r"[^a-z0-9]+", str(path).lower()):
        if token in ALIASES:
            return ALIASES[token]
    return None


LEVEL_MAP = {
    "V": "DEBUG", "D": "DEBUG", "DEBUG": "DEBUG", "TRACE": "DEBUG",
    "I": "INFO", "INFO": "INFO", "NOTICE": "INFO", "INFORMATION": "INFO",
    "W": "WARN", "WARN": "WARN", "WARNING": "WARN",
    "E": "ERROR", "ERROR": "ERROR", "ERR": "ERROR", "SEVERE": "ERROR", "FAILURE": "ERROR",
    "F": "FATAL", "FATAL": "FATAL", "CRITICAL": "FATAL", "CRIT": "FATAL",
    "ALERT": "FATAL", "EMERG": "FATAL", "PANIC": "FATAL",
}

# Used only when a dataset has no level field; such rows get level_source='keyword'.
KEYWORD_LEVELS = [
    ("FATAL", r"\b(?:fatal|panic|critical|kernel panic)\b"),
    ("ERROR", r"\b(?:error|errors|fail|failed|failure|exception|refused|timed? ?out|unreachable)\b"),
    ("WARN", r"\b(?:warn|warning|deprecated|retry|retrying)\b"),
]


def load_labels(dataset, text):
    """Parse a Loghub label file into {entity_id: label_detail}."""
    labels = {}
    if dataset == "HDFS":  # anomaly_label.csv: BlockId,Label
        for line in text.splitlines()[1:]:
            parts = line.strip().split(",")
            if len(parts) == 2:
                labels[parts[0]] = parts[1]
    elif dataset == "Hadoop":  # sections "Machine down:" followed by "+ application_..."
        section = None
        for line in text.splitlines():
            line = line.strip()
            if line.endswith(":") and not line.startswith("#"):
                section = line[:-1]
            m = re.match(r"\+ " + APP_ID, line)
            if m and section:
                labels[m.group(1)] = section
    elif dataset == "OpenStack":  # one anomalous instance uuid per line
        for uuid in re.findall(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", text):
            labels[uuid] = "Anomaly"
    return labels
