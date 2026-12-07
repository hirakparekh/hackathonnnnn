import pandas as pd
import pytest

from logpulse.formats import detect_dataset, load_labels
from logpulse.ingest import parse_chunk

# (dataset, line, expected fields)
CASES = [
    ("HDFS", "081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_38865049064139660 terminating",
     dict(level="INFO", component="dfs.DataNode$PacketResponder", entity_id="blk_38865049064139660", timestamp="2008-11-09 20:36:15")),
    ("Hadoop", "2015-10-17 15:38:04,118 INFO [main] org.apache.hadoop.metrics2.impl.MetricsConfig: loaded properties from hadoop-metrics2.properties",
     dict(level="INFO", component="org.apache.hadoop.metrics2.impl.MetricsConfig", timestamp="2015-10-17 15:38:04.118")),
    ("Spark", "17/06/09 20:10:40 INFO executor.CoarseGrainedExecutorBackend: Registered signal handlers for [TERM, HUP, INT]",
     dict(level="INFO", component="executor.CoarseGrainedExecutorBackend", timestamp="2017-06-09 20:10:40")),
    ("Zookeeper", "2015-07-29 17:41:41,714 - INFO  [QuorumPeer[myid=1]/0:0:0:0:0:0:0:0:2181:QuorumPeer@670] - LOOKING",
     dict(level="INFO", component="QuorumPeer", message="LOOKING")),
    ("OpenStack", 'nova-api.log.2017-05-14_21:27:04 2017-05-14 19:39:01.650 25746 INFO nova.osapi_compute.wsgi.server [req-c26a7d54 113d 54fa - - -] 10.11.10.1 "GET /v2/54fa/servers/3edec1e4-9678-4a3a-a21b-a145a4ee5e61 HTTP/1.1" status: 200 len: 1708 time: 0.2011580',
     dict(level="INFO", service="nova-api", status_code=200, latency_s=0.201158, timestamp="2017-05-14 19:39:01.650")),
    ("BGL", "- 1117838570 2005.06.03 R02-M1-N0-C:J12-U11 2005-06-03-15.42.50.363779 R02-M1-N0-C:J12-U11 RAS KERNEL INFO instruction cache parity error corrected",
     dict(level="INFO", host="R02-M1-N0-C:J12-U11", label=0, timestamp="2005-06-03 15:42:50.363779")),
    ("BGL", "KERNDTLB 1118536327 2005.06.11 R30-M0-N9-C:J16-U01 2005-06-11-17.32.07.581048 R30-M0-N9-C:J16-U01 RAS KERNEL FATAL data TLB error interrupt",
     dict(level="FATAL", label=1, label_detail="KERNDTLB")),
    ("HPC", "2557285 node-233 unix.hw state_change.unavailable 1072945921 1 Component State Change: Component \\042alt0\\042 is in the unavailable state (HWID=1328)",
     dict(host="node-233", component="unix.hw", level="INFO", level_source="keyword", timestamp="2004-01-01 08:32:01")),
    ("HPC", "460903 resourcemgmtdaeomon node-25 server subsys 1145552216 1 failed to configure resourcemgmt subsystem err = 10",
     dict(level="ERROR", message="failed to configure resourcemgmt subsystem err = 10")),
    ("Thunderbird", "- 1131566461 2005.11.09 dn228 Nov 9 12:01:01 dn228/dn228 crond(pam_unix)[2915]: session closed for user root",
     dict(host="dn228", component="crond(pam_unix)", pid="2915", label=0)),
    ("Windows", r"2016-09-28 04:30:30, Info                  CBS    Loaded Servicing Stack v6.1.7601.23505 with Core: C:\Windows\winsxs\cbscore.dll",
     dict(level="INFO", component="CBS", timestamp="2016-09-28 04:30:30")),
    ("Linux", "Jun  9 06:06:20 combo syslogd 1.4.1: restart.",
     dict(host="combo", component="syslogd 1.4.1", message="restart.")),
    ("Mac", "Jul  1 09:00:55 calvisitor-10-105-160-95 kernel[0]: AirPort: Link Down on awdl0. Reason 1 (Unspecified).",
     dict(component="kernel", pid="0", message="AirPort: Link Down on awdl0. Reason 1 (Unspecified).", ts_year_assumed=True)),
    ("Android", "12-17 19:31:36.263  1795  1825 I PowerManager_screenOn: DisplayPowerStatesetColorFadeLevel: level=1.0",
     dict(level="INFO", pid="1795", component="PowerManager_screenOn", message="DisplayPowerStatesetColorFadeLevel: level=1.0")),
    ("HealthApp", "20171223-22:15:29:606|Step_LSC|30002312|onStandStepChanged 3579",
     dict(component="Step_LSC", pid="30002312", timestamp="2017-12-23 22:15:29.606")),
    ("HealthApp", "201811-0:0:0:190|Step_LSC|30002312|processHandleBroadcastAction action:android.intent.action.TIME_TICK",
     dict(component="Step_LSC")),
    ("BGL", "- 1120866514 2005.07.08 R02-M1-N8-C:J13-U01 2005-07-08-16.48.34.004234 R02-M1-N8-C:J13-U01 RAS KERNEL FATAL",
     dict(level="FATAL", message="")),
    ("HPC", "48124  clusterfilesystem fdmn.full 1076621893 1 ServerFileSystem: ServerFileSystem domain root_domain is full",
     dict(component="clusterfilesystem", message="ServerFileSystem: ServerFileSystem domain root_domain is full")),
    ("HPC", "101441 Interconnect-1T03 switch_module control 1077729220 -1 power/control ok",
     dict(host="Interconnect-1T03", message="power/control ok")),
    ("Apache","[Thu Jun 09 06:07:04 2005] [notice] LDAP: SSL support unavailable",
     dict(level="INFO", timestamp="2005-06-09 06:07:04")),
    ("OpenSSH", "Dec 10 06:55:46 LabSZ sshd[24200]: Invalid user webmaster from 173.234.31.186",
     dict(host="LabSZ", component="sshd", pid="24200", message="Invalid user webmaster from 173.234.31.186")),
    ("Proxifier", "[10.30 16:51:56] svchost.exe *64 - proxy.cse.cuhk.edu.hk:5070 close, 303 bytes sent, 275 bytes received, lifetime <1 sec",
     dict(component="svchost.exe *64")),
    ("Proxifier", "[07.26 17:23:53] (Automatic DNS mode detection) Local DNS service is unavailable.",
     dict(message="(Automatic DNS mode detection) Local DNS service is unavailable.")),
    ("OpenStack", "nova-compute.log.1.2017-05-17_12:02:35 2017-05-16 16:30:35.360 2931 ERROR oslo_service.periodic_task",
     dict(level="ERROR", component="oslo_service.periodic_task", message="")),
    ("mystery", "2024-01-05 10:00:00,123 something failed badly",
     dict(level="ERROR", timestamp="2024-01-05 10:00:00.123")),
]


@pytest.mark.parametrize("dataset,line,expected", CASES, ids=[c[0] for c in CASES])
def test_parse_line(dataset, line, expected):
    row = parse_chunk([line], 1, dataset, "x.log", None, {}).iloc[0]
    assert row["parsed"]
    for k, v in expected.items():
        got = row[k]
        if k == "timestamp":
            v = pd.Timestamp(v)
        assert got == v, f"{k}: {got!r} != {v!r}"


def test_unparsed_line_is_kept_with_previous_timestamp():
    df = parse_chunk(["2015-10-17 15:38:04,118 ERROR [main] a.B: boom", "\tat java.lang.Thread.run"],
                     1, "Hadoop", "x.log", None, {})
    assert list(df["parsed"]) == [True, False]
    assert df["message"].iloc[1] == "\tat java.lang.Thread.run"
    assert df["timestamp"].iloc[1] == df["timestamp"].iloc[0]


def test_year_rollover_for_yearless_logs():
    df = parse_chunk(["Dec 31 23:59:59 h sshd[1]: a", "Jan  1 00:00:01 h sshd[1]: b"], 1, "OpenSSH", "x.log", None, {})
    assert df["timestamp"].iloc[1] - df["timestamp"].iloc[0] == pd.Timedelta(seconds=2)


def test_entity_labels():
    labels = load_labels("Hadoop", "Normal:\n+ application_1_0005\nDisk full:\n+ application_1_0001\n")
    df = parse_chunk(["2015-10-17 15:38:04,118 INFO [main] a.B: x"], 1, "Hadoop",
                     "Hadoop.zip!application_1_0001/container_1.log", labels, {})
    assert (df["entity_id"].iloc[0], df["label"].iloc[0], df["label_detail"].iloc[0]) == ("application_1_0001", 1, "Disk full")


def test_detect_dataset():
    assert detect_dataset("openstack dataset/openstack_normal1.log") == "OpenStack"
    assert detect_dataset("SSH.tar.gz/SSH.log") == "OpenSSH"
    assert detect_dataset("Android_v1.zip/Android.log") == "Android"
    assert detect_dataset("random/thing.log") is None
