"""Luồng Step Functions của một lần chạy, lần chạy cha / con, đường dẫn S3, log Python shell (12-27)."""
import datetime as dt

import pytest

from apps.web import workspace as WS

T0 = dt.datetime(2026, 12, 27, 4, 58, 22, tzinfo=dt.timezone.utc)


def at(s):
    return T0 + dt.timedelta(seconds=s)


def test_parse_history_steps_and_failure():
    ev = [
        {"type": "ExecutionStarted", "timestamp": at(0)},
        {"type": "TaskStateEntered", "timestamp": at(0), "stateEnteredEventDetails": {"name": "AcquireLease"}},
        {"type": "TaskSucceeded", "timestamp": at(1)},
        {"type": "TaskStateExited", "timestamp": at(1), "stateExitedEventDetails": {"name": "AcquireLease"}},
        {"type": "TaskStateEntered", "timestamp": at(1), "stateEnteredEventDetails": {"name": "RunGlueJobSized"}},
        {"type": "TaskFailed", "timestamp": at(30), "taskFailedEventDetails": {"error": "States.TaskFailed", "cause": "SystemExit: 1"}},
        {"type": "TaskStateExited", "timestamp": at(30), "stateExitedEventDetails": {"name": "RunGlueJobSized"}},
        {"type": "TaskStateEntered", "timestamp": at(30), "stateEnteredEventDetails": {"name": "RecordFailure"}},
    ]
    s = WS.parse_history(ev)
    assert [x["name"] for x in s] == ["AcquireLease", "RunGlueJobSized", "RecordFailure"]
    assert s[0]["status"] == "SUCCEEDED" and s[0]["seconds"] == 1.0
    assert s[1]["status"] == "FAILED" and "SystemExit: 1" in s[1]["error"] and s[1]["seconds"] == 29.0
    assert s[2]["status"] == "RUNNING" and s[2]["ended_at"] is None


def test_parse_history_retry_then_success():
    ev = [{"type": "TaskStateEntered", "timestamp": at(0), "stateEnteredEventDetails": {"name": "RunGlueJobSized"}},
          {"type": "TaskFailed", "timestamp": at(5), "taskFailedEventDetails": {"error": "Glue.ConcurrentRunsExceededException"}},
          {"type": "TaskSucceeded", "timestamp": at(40)},
          {"type": "TaskStateExited", "timestamp": at(40), "stateExitedEventDetails": {"name": "RunGlueJobSized"}}]
    s = WS.parse_history(ev)
    assert s[0]["status"] == "SUCCEEDED" and "ConcurrentRuns" in s[0]["error"]


def test_execution_arn_checked():
    with pytest.raises(LookupError):
        WS.execution_flow(None, "arn:aws:states:ap-southeast-1:123456789012:execution:other-runner:x")
    with pytest.raises(LookupError):
        WS.execution_flow(None, "not-an-arn")


def test_job_paths():
    p = WS.job_paths("src", "corebank/card", None, "fingraph-lakehouse-dev-1", None)
    assert p["landing"] == "s3://fingraph-lakehouse-dev-1/landing/corebank/card/"
    assert p["manifests"] == "s3://fingraph-lakehouse-dev-1/landing/_manifests/corebank/card/" and p["silver"] is None
    q = WS.job_paths("slv", "corebank/card", "silver_corebank.card", "b", "s3://b/track-a/silver_corebank.db/card")
    assert q["silver"].endswith("silver_corebank.db/card") and q["silver_table"] == "silver_corebank.card"
    assert WS.job_paths("src", None, None, None, None)["landing"] is None


def test_run_row_parent_and_manifest():
    r = WS.run_row({"run_id": "eba8"}, {"manifest": "landing/_manifests/corebank/card/x.json",
                                         "trigger": {"type": "upstream", "parent_job_id": "src.corebank_card", "parent_run_id": "1115"}})
    assert r["parent"] == {"job_id": "src.corebank_card", "run_id": "1115"} and r["manifest"].endswith("x.json")
    assert WS.run_row({"run_id": "a"}, {"trigger": {"type": "manual", "user": "u"}})["parent"] is None


class NotFound(Exception):
    pass


NotFound.__name__ = "ResourceNotFoundException"


class Logs:
    def __init__(self, groups):
        self.groups, self.asked = groups, []

    def get_log_events(self, logGroupName, **kw):
        self.asked.append(logGroupName)
        if logGroupName not in self.groups:
            raise NotFound("ResourceNotFoundException")
        return {"events": [{"timestamp": 1798347502000, "message": "Code ETL: s3://x/etl.zip\n"}]}


class Sess:
    def __init__(self, c):
        self.c = c

    def client(self, *_a, **_k):
        return self.c


def test_run_logs_falls_back_to_python_shell_group():
    lg = Logs({"/aws-glue/python-jobs/output"})
    out = WS.run_logs(Sess(lg), "jr_" + "a" * 64, "output")
    assert lg.asked == ["/aws-glue/jobs/output", "/aws-glue/python-jobs/output"]
    assert out["group"] == "/aws-glue/python-jobs/output" and out["lines"][0]["text"] == "Code ETL: s3://x/etl.zip"
    none = WS.run_logs(Sess(Logs(set())), "jr_" + "a" * 64, "error")
    assert none["lines"] == [] and none["note"]


class Table:
    def __init__(self, items):
        self.items, self.kw = items, []

    def query(self, **kw):
        self.kw.append(kw)
        return {"Items": self.items}


class Res:
    def __init__(self, t):
        self.t = t

    def Table(self, _name):
        return self.t


class RSess:
    def __init__(self, t):
        self.t = t

    def resource(self, *_a, **_k):
        return Res(self.t)


def test_chained_runs(monkeypatch):
    monkeypatch.setattr(WS, "_layer_tables", lambda layer: ("cfg", "log"))
    arn = "arn:aws:states:ap-southeast-1:123456789012:execution:fingraph-dev-job-runner:slv-corebank_card-eba8"
    t = Table([{"run_key": "ORCH#eba8", "run_id": "eba8", "orch_status": "SUCCEEDED", "requested_at": "2026-12-27T04:59:22+00:00", "execution_arn": arn}])
    out = WS.chained_runs(RSess(t), "src.corebank_card", "1115", ["slv.corebank_card", "src.bad"])
    assert len(out) == 1 and out[0]["job_id"] == "slv.corebank_card" and out[0]["status"] == "SUCCEEDED"
    assert out[0]["console"].endswith("#/v2/executions/details/" + arn)
    assert len(t.kw) == 1          # chỉ hỏi entry silver
