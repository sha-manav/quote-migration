"""Self-tests for parity/run.py.

The harness is run as a subprocess against parity/tests/fake_service.py, a
fake of the PHP service. A is always faithful (or deliberately broken for the
exit-code-2 tests); B carries exactly one mutation that run.py must report.
"""
import concurrent.futures
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile

import pytest

TESTS = os.path.dirname(os.path.abspath(__file__))
PARITY = os.path.dirname(TESTS)
RUN_PY = os.path.join(PARITY, "run.py")
FAKE = os.path.join(TESTS, "fake_service.py")
sys.path.insert(0, PARITY)

import run  # noqa: E402

FAST = ["--cases", "valid-3,valid-1,path-root-get", "--no-startup", "--quiet-ms", "300",
        "--min-wait-ms", "100", "--flush-ms", "50", "--metric-interval-ms", "100",
        "--start-timeout", "30", "-q"]

FAITHFUL = "env -u FAKE_MUTATION %s %s" % (shlex.quote(sys.executable), shlex.quote(FAKE))


def fake(mutation):
    return "env FAKE_MUTATION=%s %s %s" % (mutation, shlex.quote(sys.executable), shlex.quote(FAKE))


# mutation -> regex every difference path must match (the mutation changes
# exactly one thing, so nothing outside that area may differ)
MUTATIONS = {
    "status": r"^valid-\d\.http\.status$",
    "header": r"^valid-\d\.http\.headers\[\d+\](\[\d\])?$",
    "body": r"^valid-\d\.http\.body\.data$",
    "stdout": r"^valid-\d\.stdout\[0\]$",
    # the log record's "span" field is the name of the span it belongs to
    "span_name": r"^valid-\d\.telemetry\.(spans\[0\]\.children\[0\]\.name|logs\[0\]\.span)$",
    "span_kind": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.kind$",
    "attr_value": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.attributes\.demo\.shipping\.quote\.cost\.total\[1\]$",
    "attr_type": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.attributes\.demo\.shipping\.quote\.items_count\[[01]\]$",
    "attr_type_string": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.attributes\.demo\.shipping\.quote\.items_count\[[01]\]$",
    "event": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.events\[0\]\.name$",
    "event_drop": r"^valid-\d\.telemetry\.spans\[0\]\.children\[0\]\.events(\.length|\[\d\].*)$",
    "log_body": r"^valid-\d\.telemetry\.logs\[0\]\.body\[1\]$",
    "metric_value": r"^(valid-\d\.telemetry\.metrics\[0\]\.delta\[1\]|metrics-final\.metrics\[\d\]\.value\[1\])$",
}

# the areas the task names: at least one difference must hit each of these
EXPECT_AREA = {
    "status": "http.status",
    "header": "http.headers",
    "body": "http.body",
    "stdout": "stdout",
    "span_name": ".name",
    "span_kind": ".kind",
    "attr_value": ".attributes.",
    "attr_type": ".attributes.",
    "attr_type_string": ".attributes.",
    "event": ".events",
    "event_drop": ".events",
    "log_body": "telemetry.logs",
    "metric_value": "metric",
}


def harness(a, b, tmp, name, extra=None):
    report = os.path.join(tmp, name + ".json")
    cmd = [sys.executable, RUN_PY, "--a", a, "--b", b, "--report", report] + (extra or FAST)
    proc = subprocess.run(cmd, cwd=tempfile.gettempdir(), capture_output=True, text=True, timeout=240)
    data = None
    if os.path.exists(report):
        with open(report, encoding="utf-8") as fh:
            data = json.load(fh)
    return {"code": proc.returncode, "stdout": proc.stdout, "stderr": proc.stderr, "report": data}


def differences(result):
    return [dict(d, path="%s.%s" % (c["name"], d["path"]) if d["path"] else c["name"])
            for c in result["report"]["cases"] for d in c["differences"]]


@pytest.fixture(scope="session")
def runs(tmp_path_factory):
    tmp = str(tmp_path_factory.mktemp("harness"))
    jobs = {"baseline": (FAITHFUL, FAITHFUL),
            "no_server_span": (fake("no_server_span"), FAITHFUL),
            "b_exits": (FAITHFUL, "false"),
            "b_missing_script": (FAITHFUL, "%s %s" % (shlex.quote(sys.executable),
                                                       os.path.join(tmp, "missing.py"))),
            "b_missing_binary": (FAITHFUL, os.path.join(tmp, "no-such-binary")),
            "a_exits": ("false", FAITHFUL),
            "b_never_listens": (FAITHFUL, "sleep 60")}
    for m in MUTATIONS:
        jobs["mut_" + m] = (FAITHFUL, fake(m))
    jobs["mut_swapped_status"] = (fake("status"), FAITHFUL)
    extra = {"b_never_listens": [x if x != "30" else "2" for x in FAST]}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = {n: pool.submit(harness, a, b, tmp, n, extra.get(n)) for n, (a, b) in jobs.items()}
        return {n: f.result() for n, f in futures.items()}


def test_baseline_has_no_differences(runs):
    r = runs["baseline"]
    assert r["code"] == 0, r["stdout"] + r["stderr"]
    assert r["report"]["difference_count"] == 0
    assert r["report"]["errors"] == []
    assert r["report"]["ok"] is True
    names = [c["name"] for c in r["report"]["cases"]]
    assert sorted(names) == sorted(["service-start", "valid-1", "valid-3", "path-root-get",
                                    "service-stop", "metrics-final"])
    assert all(r["report"]["required_checks_side_a"].values())


def test_baseline_observations_look_like_php(runs):
    cases = {c["name"]: c for c in runs["baseline"]["report"]["cases"]}
    obs = cases["valid-3"]["a"]
    assert obs["http"]["status"] == 200
    assert obs["http"]["body"] == {"encoding": "utf-8", "data": "26.97"}
    assert ["server", "ReactPHP/1"] in obs["http"]["headers"]
    assert obs["stdout"] == ['[<timestamp>] "POST /getquote HTTP/1.1" 200 5 ']
    server = obs["telemetry"]["spans"][0]
    assert (server["name"], server["kind"]) == ("POST /getquote", "SPAN_KIND_SERVER")
    calc = server["children"][0]
    assert calc["name"] == "calculate-quote"
    assert calc["attributes"]["demo.shipping.quote.items_count"] == ["int", 3]
    assert calc["attributes"]["demo.shipping.quote.cost.total"] == ["double", 26.97]
    assert [e["name"] for e in calc["events"]] == ["Calculating quote",
                                                    "Quote calculated, returning its value"]
    assert obs["telemetry"]["logs"][0]["body"] == ["string", "Calculated quote"]
    metric = obs["telemetry"]["metrics"][0]
    assert metric["name"] == "quotes" and metric["delta"] == ["int", 1]
    assert cases["path-root-get"]["a"]["http"]["body"] == run.NOT_COMPARED
    assert cases["service-stop"]["a"]["exit_code_after_sigterm"] == 0


@pytest.mark.parametrize("mutation", sorted(MUTATIONS))
def test_mutation_is_detected(runs, mutation):
    r = runs["mut_" + mutation]
    assert r["code"] == 1, "exit %s\n%s%s" % (r["code"], r["stdout"], r["stderr"])
    assert r["report"]["errors"] == []
    diffs = differences(r)
    assert diffs, "no difference reported"
    assert any(EXPECT_AREA[mutation] in d["path"] for d in diffs), [d["path"] for d in diffs]
    stray = [d["path"] for d in diffs if not re.match(MUTATIONS[mutation], d["path"])]
    assert not stray, "differences outside the mutated area: %s" % stray
    assert not any(d["path"].startswith("path-root-get") for d in diffs)


def test_difference_values_name_both_sides(runs):
    diffs = differences(runs["mut_status"])
    assert {(d["a"], d["b"]) for d in diffs} == {(200, 201)}
    diffs = differences(runs["mut_attr_type"])
    assert {("int" if d["a"] == "int" else "num", d["b"]) for d in diffs} >= {("int", "double")}
    assert {d["b"] for d in differences(runs["mut_metric_value"])} == {2}


def test_mutation_on_side_a_is_also_a_difference(runs):
    r = runs["mut_swapped_status"]
    assert r["code"] == 1
    assert {(d["a"], d["b"]) for d in differences(r)} == {(201, 200)}


def test_side_a_without_server_span_fails_loudly(runs):
    r = runs["no_server_span"]
    assert r["code"] == 2, r["stdout"] + r["stderr"]
    assert "SERVER span" in r["stdout"]
    assert r["report"]["required_checks_side_a"]["SERVER span"] is False
    assert r["report"]["ok"] is False
    assert any("no SERVER span" in e for e in r["report"]["errors"])


@pytest.mark.parametrize("name", ["b_exits", "b_missing_script", "b_missing_binary", "a_exits"])
def test_service_that_fails_to_start_is_an_error(runs, name):
    r = runs[name]
    assert r["code"] == 2, r["stdout"] + r["stderr"]
    assert "failed to start" in r["stderr"]
    assert r["report"]["ok"] is False
    assert any("failed to start" in e for e in r["report"]["errors"])
    assert r["report"]["cases"] == []


def test_service_that_never_listens_is_an_error(runs):
    r = runs["b_never_listens"]
    assert r["code"] == 2, r["stdout"] + r["stderr"]
    assert "did not listen" in r["stderr"]


# -- unit tests of run.py functions (no services) ---------------------------

def test_diff_distinguishes_int_from_double():
    out = run.diff(["int", 1], ["double", 1.0])
    assert [d["path"] for d in out] == ["[0]", "[1]"]
    assert run.diff({"v": 1}, {"v": 1.0}) == [{"path": "v", "a": 1, "b": 1.0}]
    assert run.diff({"v": "1"}, {"v": 1}) == [{"path": "v", "a": "1", "b": 1}]
    assert run.diff({"v": True}, {"v": 1}) == [{"path": "v", "a": True, "b": 1}]


def test_diff_equal_and_structure():
    assert run.diff({"a": [1, {"b": "x"}]}, {"a": [1, {"b": "x"}]}) == []
    out = run.diff({"a": [1, 2], "k": 1}, {"a": [1], "z": 2})
    assert {"path": "a.length", "a": 2, "b": 1} in out
    assert {"path": "a[1]", "a": 2, "b": "<missing>"} in out
    assert {"path": "k", "a": 1, "b": "<missing>"} in out
    assert {"path": "z", "a": "<missing>", "b": 2} in out


def test_replace_port():
    assert run.replace_port("Listening on: 0.0.0.0:5537", 5537) == "Listening on: 0.0.0.0:{PORT}"
    assert run.replace_port("http://quote:5537/getquote", 5537) == "http://quote:{PORT}/getquote"
    assert run.replace_port("f('localhost:55...')", 5537) == "f('localhost:{PORT}...')"
    assert run.replace_port("no port here", 5537) == "no port here"


def test_normalize_stdout_timestamps_and_sizes():
    lines = [b'[2026-01-01 00:00:00+00:00] "POST /getquote HTTP/1.1" 200 5 \n',
             b'[2031-12-31 23:59:59-05:00] "POST /getquote HTTP/1.1" 200 5 \n',
             b"Listening on: 0.0.0.0:4000\n", b"[not a timestamp] x"]
    out = run.normalize_stdout(lines, port=4000)
    assert out[0] == out[1] == '[<timestamp>] "POST /getquote HTTP/1.1" 200 5 '
    assert out[2:] == ["Listening on: 0.0.0.0:{PORT}", "[not a timestamp] x"]
    sized = run.normalize_stdout([lines[0]], strip_sizes=True)
    assert sized == ['[<timestamp>] "POST /getquote HTTP/1.1" 200 <size> ']


def resp(status, headers, body=b"x"):
    return {"status": status, "headers": headers, "body": body}


def test_normalize_http_d8_keeps_only_status_content_type_allow():
    headers = [("Content-Type", "text/html"), ("Allow", "POST"), ("Server", "ReactPHP/1"),
               ("Content-Length", "99"), ("Date", "Thu, 01 Jan 2026 00:00:00 GMT")]
    for status in (404, 405):
        out = run.normalize_http({"request": {}}, resp(status, headers, b"<trace>"))
        assert out == {"status": status, "headers": [["allow", "POST"], ["content-type", "text/html"]],
                       "body": run.NOT_COMPARED}
    out = run.normalize_http({"request": {"error_page": True}}, resp(200, headers))
    assert out["body"] == run.NOT_COMPARED and len(out["headers"]) == 2


def test_normalize_http_keeps_everything_for_other_statuses():
    headers = [("Server", "ReactPHP/1"), ("Date", "Thu, 01 Jan 2026 00:00:00 GMT"),
               ("Content-Type", "application/json")]
    out = run.normalize_http({"request": {}}, resp(200, headers, b"26.97"))
    assert out["status"] == 200
    assert out["headers"] == [["content-type", "application/json"], ["date", "<valid HTTP-date>"],
                              ["server", "ReactPHP/1"]]
    assert out["body"] == {"encoding": "utf-8", "data": "26.97"}
    bad = run.normalize_http({"request": {}}, resp(200, [("Date", "yesterday")]))
    assert bad["headers"] == [["date", "<INVALID HTTP-date: yesterday>"]]
    binary = run.normalize_http({"request": {}}, resp(200, [], b"\xff"))
    assert binary["body"]["encoding"] == "base64"
    assert run.normalize_http({}, {"error": "boom"}) == {"error": "boom"}
