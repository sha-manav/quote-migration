#!/usr/bin/env python3
"""Differential parity harness for the quote service.

  python3 parity/run.py --list-cases
  python3 parity/run.py --a php --b go [--report parity/out/php-go.json]
  python3 parity/run.py --check-golden go
  python3 parity/run.py --record-golden php

A service is "php", "go" or "kotlin" (scripts/start-<name>.sh) or any shell
command line (used by the self-tests in parity/tests). Each service gets a
free QUOTE_PORT and its own OTLP/HTTP protobuf stub receiver (parity/otlp.py),
configured only through standard OTEL_* variables. Every case in parity/cases
is replayed against both services; HTTP responses, stdout and telemetry are
normalized (parity/README.md, "Normalization rules") and compared.

Exit codes: 0 = zero differences, 1 = differences, 2 = harness or service
error (a service did not start, side A produced no SERVER span, ...).
"""
import argparse
import base64
import glob
import http.client
import json
import math
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
from email.utils import parsedate_to_datetime

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)

from otlp import Receiver  # noqa: E402
from opentelemetry.proto.logs.v1 import logs_pb2  # noqa: E402
from opentelemetry.proto.trace.v1 import trace_pb2  # noqa: E402

CASES_DIR = os.path.join(HERE, "cases")
GOLDEN_DIR = os.path.join(HERE, "golden")
OUT_DIR = os.path.join(HERE, "out")
KNOWN_SERVICES = ("php", "go", "kotlin")

# Host header sent when a case does not set one: the address the demo's
# shipping service uses (QUOTE_ADDR=quote:8090), identical for both sides.
DEFAULT_HOST = "quote:8090"
NOT_COMPARED = "<not compared (D8)>"
D8_STATUSES = (404, 405)

TS_RE = re.compile(r"^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}\]")
ACCESS_SIZE_RE = re.compile(r'^(\[<timestamp>\] ".*" \d{3}) \d+ $')
TRACEPARENT_RE = re.compile(r"^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$")


class HarnessError(Exception):
    """A failure that must not be reported as a pass (exit code 2)."""


# --------------------------------------------------------------------------
# cases

def load_cases():
    cases, seen = [], set()
    for path in sorted(glob.glob(os.path.join(CASES_DIR, "*.json"))):
        with open(path, encoding="utf-8") as fh:
            items = json.load(fh)
        for case in items:
            name = case.get("name")
            if not name or name in seen:
                raise HarnessError("%s: missing or duplicate case name %r" % (path, name))
            if not case.get("tags"):
                raise HarnessError("%s: case %s has no tags" % (path, name))
            if ("request" in case) == ("startup" in case):
                raise HarnessError("%s: case %s needs exactly one of request/startup" % (path, name))
            seen.add(name)
            case["file"] = os.path.relpath(path, REPO)
            cases.append(case)
    return cases


def select_cases(cases, names=None, tags=None, no_startup=False):
    if names:
        missing = set(names) - {c["name"] for c in cases}
        if missing:
            raise HarnessError("unknown case(s): %s" % ", ".join(sorted(missing)))
    out = []
    for c in cases:
        if names and c["name"] not in names:
            continue
        if tags and not set(tags) & set(c["tags"]):
            continue
        if no_startup and "startup" in c:
            continue
        out.append(c)
    return out


def request_body(req):
    if "body_b64" in req:
        return base64.b64decode(req["body_b64"])
    if req.get("body") is not None:
        return req["body"].encode("utf-8")
    return None


def build_request(req):
    method, path = req.get("method", "POST"), req.get("path", "/getquote")
    headers = [tuple(h) for h in req.get("headers", [])]
    names = {h[0].lower() for h in headers}
    body = request_body(req)
    lines = ["%s %s HTTP/1.1" % (method, path)]
    if "host" not in names:
        lines.append("Host: " + DEFAULT_HOST)
    lines += ["%s: %s" % h for h in headers]
    if body is not None and "content-length" not in names and not req.get("omit_content_length"):
        lines.append("Content-Length: %d" % len(body))
    if "connection" not in names:
        lines.append("Connection: close")
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + (body or b"")


def incoming_traceparent(case):
    for name, value in case.get("request", {}).get("headers", []):
        if name.lower() == "traceparent":
            m = TRACEPARENT_RE.match(value.strip().lower())
            if m:
                return m.group(1), m.group(2)
    return None


# --------------------------------------------------------------------------
# services

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def service_command(spec):
    if spec in KNOWN_SERVICES:
        return [os.path.join(REPO, "scripts", "start-%s.sh" % spec)]
    return shlex.split(spec)


def base_env(receiver_endpoint, args):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("OTEL_") and k not in ("QUOTE_PORT", "IPV6_ENABLED")}
    env.update({
        "OTEL_SERVICE_NAME": "quote",
        "OTEL_EXPORTER_OTLP_ENDPOINT": receiver_endpoint,
        "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
        "OTEL_TRACES_EXPORTER": "otlp",
        "OTEL_METRICS_EXPORTER": "otlp",
        "OTEL_LOGS_EXPORTER": "otlp",
        "OTEL_BSP_SCHEDULE_DELAY": str(args.flush_ms),
        "OTEL_BLRP_SCHEDULE_DELAY": str(args.flush_ms),
        "OTEL_METRIC_EXPORT_INTERVAL": str(args.metric_interval_ms),
    })
    # the stub receivers are on 127.0.0.1; never route them through a proxy
    for k in ("NO_PROXY", "no_proxy"):
        env[k] = ",".join(x for x in (env.get(k), "127.0.0.1", "localhost") if x)
    return env


class Service:
    def __init__(self, label, spec, args, env_changes=None, log_name=None):
        self.label, self.spec, self.args = label, spec, args
        self.receiver = Receiver()
        self.port = free_port()
        self.env = base_env(self.receiver.endpoint, args)
        self.env["QUOTE_PORT"] = str(self.port)
        for k, v in (env_changes or {}).items():
            if v is None:
                self.env.pop(k, None)
            else:
                self.env[k] = v.replace("{PORT}", str(self.port))
        log_dir = os.path.join(OUT_DIR, "logs", "run-%d" % os.getpid())
        os.makedirs(log_dir, exist_ok=True)
        self.stderr_path = os.path.join(log_dir, "%s.stderr" % (log_name or label))
        self.lines = []
        self.lock = threading.Lock()
        self.proc = None
        self.stderr_fh = None

    def start(self):
        cmd = service_command(self.spec)
        if self.spec in KNOWN_SERVICES and not os.access(cmd[0], os.X_OK):
            raise HarnessError("%s: %s is missing or not executable" % (self.label, cmd[0]))
        self.stderr_fh = open(self.stderr_path, "wb")
        try:
            self.proc = subprocess.Popen(cmd, cwd=REPO, env=self.env, stdin=subprocess.DEVNULL,
                                         stdout=subprocess.PIPE, stderr=self.stderr_fh,
                                         start_new_session=True)
        except OSError as exc:
            raise HarnessError("%s (%s) could not be executed: %s" % (self.label, self.spec, exc))
        threading.Thread(target=self._read_stdout, daemon=True).start()

    def _read_stdout(self):
        for raw in iter(self.proc.stdout.readline, b""):
            with self.lock:
                self.lines.append(raw)

    def stdout_count(self):
        with self.lock:
            return len(self.lines)

    def stdout_since(self, start):
        with self.lock:
            return list(self.lines[start:])

    def stderr_tail(self, n=25):
        try:
            with open(self.stderr_path, "rb") as fh:
                data = fh.read().decode("utf-8", "replace").splitlines()
            return "\n".join(data[-n:])
        except OSError:
            return ""

    def wait_ready(self, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            code = self.proc.poll()
            if code is not None:
                raise HarnessError("%s (%s) exited with code %s before listening on port %d.\n"
                                   "stderr tail (%s):\n%s" % (self.label, self.spec, code, self.port,
                                                              self.stderr_path, self.stderr_tail()))
            try:
                socket.create_connection(("127.0.0.1", self.port), 0.5).close()
                return
            except OSError:
                time.sleep(0.1)
        self.kill()
        raise HarnessError("%s (%s) did not listen on port %d within %ss. stderr tail:\n%s"
                           % (self.label, self.spec, self.port, timeout, self.stderr_tail()))

    def wait_line(self, prefix, timeout):
        """Wait for a stdout line starting with prefix, or for the process to exit."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if any(l.startswith(prefix.encode()) for l in self.lines):
                    return True
            if self.proc.poll() is not None:
                return False
            time.sleep(0.05)
        return False

    def stop(self, timeout=10):
        """SIGTERM (what docker stop sends), then SIGKILL. Returns the exit code."""
        if self.proc is None:
            return None
        if self.proc.poll() is None:
            try:
                self.proc.send_signal(signal.SIGTERM)
                self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                pass
        code = self.proc.poll()
        self.kill()
        return code if code is not None else self.proc.returncode

    def kill(self):
        if self.proc is None:
            return
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        try:
            self.proc.wait(5)
        except subprocess.TimeoutExpired:
            pass

    def close(self):
        self.kill()
        self.receiver.close()
        if self.stderr_fh:
            self.stderr_fh.close()


# --------------------------------------------------------------------------
# HTTP

def send_request(port, case, timeout):
    req = case["request"]
    raw = build_request(req)
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout)
        sock.settimeout(timeout)
        sock.sendall(raw)
        resp = http.client.HTTPResponse(sock, method=req.get("method", "POST"))
        resp.begin()
        headers = list(resp.getheaders())
        body = resp.read()
        sock.close()
        return {"status": resp.status, "headers": headers, "body": body}
    except Exception as exc:  # noqa: BLE001 - becomes a reported difference
        return {"error": "%s: %s" % (type(exc).__name__, exc)}


def normalize_body(body):
    try:
        return {"encoding": "utf-8", "data": body.decode("utf-8")}
    except UnicodeDecodeError:
        return {"encoding": "base64", "data": base64.b64encode(body).decode()}


def d8_applies(case, status):
    """D8: 404/405 (and Slim's 405 page that OPTIONS returns with 200) compare
    only status, Content-Type and Allow; the bodies are PHP debug traces."""
    return status in D8_STATUSES or bool(case.get("request", {}).get("error_page"))


def check_http_date(value):
    try:
        ok = parsedate_to_datetime(value) is not None and value.endswith(" GMT")
    except (TypeError, ValueError):
        ok = False
    return "<valid HTTP-date>" if ok else "<INVALID HTTP-date: %s>" % value


def normalize_http(case, resp):
    if "error" in resp:
        return {"error": resp["error"]}
    status = resp["status"]
    headers = []
    for name, value in resp["headers"]:
        lname = name.lower()
        if lname == "date":
            value = check_http_date(value)
        headers.append([lname, value])
    if d8_applies(case, status):
        headers = [h for h in headers if h[0] in ("content-type", "allow")]
        body = NOT_COMPARED
    else:
        body = normalize_body(resp["body"])
    return {"status": status, "headers": sorted(headers), "body": body}


# --------------------------------------------------------------------------
# stdout

def replace_port(text, port):
    """Replace the harness-chosen QUOTE_PORT with {PORT}, including the form
    PHP prints when it cuts a string argument in a stack trace ('...:5537...')."""
    p = str(port)
    for k in range(len(p) - 1, 0, -1):
        text = text.replace(":%s...'" % p[:k], ":{PORT}...'")
    return text.replace(":" + p, ":{PORT}")


def normalize_stdout(lines, port=None, strip_sizes=False):
    out = []
    for raw in lines:
        line = raw.decode("utf-8", "backslashreplace")
        if line.endswith("\n"):
            line = line[:-1]
        line = TS_RE.sub("[<timestamp>]", line)
        if port:
            line = replace_port(line, port)
        if strip_sizes:
            line = ACCESS_SIZE_RE.sub(r"\1 <size> ", line)
        out.append(line)
    return out


# --------------------------------------------------------------------------
# telemetry

def any_value(v):
    kind = v.WhichOneof("value")
    if kind is None:
        return ["empty", None]
    if kind == "string_value":
        return ["string", v.string_value]
    if kind == "bool_value":
        return ["bool", v.bool_value]
    if kind == "int_value":
        return ["int", v.int_value]
    if kind == "double_value":
        d = v.double_value
        return ["double", d if d == d and d not in (float("inf"), float("-inf")) else repr(d)]
    if kind == "bytes_value":
        return ["bytes", v.bytes_value.hex()]
    if kind == "array_value":
        return ["array", [any_value(x) for x in v.array_value.values]]
    if kind == "kvlist_value":
        return ["kvlist", attrs(v.kvlist_value.values)]
    return [kind, str(v)]


def attrs(kvs, port=None):
    out = {}
    for kv in kvs:
        val = any_value(kv.value)
        if kv.key == "exception.stacktrace" and val[0] == "string":
            val = ["string", "<present>" if val[1] else ""]
        elif port and val[0] == "string" and (":%d" % port) in val[1]:
            val = ["string", replace_port(val[1], port)]
        elif port and val[0] == "int" and kv.key.endswith(".port") and val[1] == port:
            val = ["int", "{PORT}"]
        out[kv.key] = val
    return dict(sorted(out.items()))


def service_name(resource):
    for kv in resource.attributes:
        if kv.key == "service.name":
            return any_value(kv.value)[1]
    return None


def canon(obj):
    return json.dumps(obj, sort_keys=True)


def normalize_spans(items, port, incoming):
    raw = []
    for _, _, signal_name, msg in items:
        if signal_name != "traces":
            continue
        for rs in msg.resource_spans:
            svc = service_name(rs.resource)
            for ss in rs.scope_spans:
                for sp in ss.spans:
                    raw.append((svc, ss.scope.name, sp))
    by_id = {sp.span_id: sp for _, _, sp in raw}
    nodes = {}
    for svc, scope, sp in raw:
        nodes[sp.span_id] = {
            "name": sp.name,
            "kind": trace_pb2.Span.SpanKind.Name(sp.kind),
            "scope": scope,
            "service.name": svc,
            "status": {"code": trace_pb2.Status.StatusCode.Name(sp.status.code),
                       "message": sp.status.message},
            "attributes": attrs(sp.attributes, port),
            "events": [{"name": e.name, "attributes": attrs(e.attributes, port)} for e in sp.events],
            "links": len(sp.links),
            "children": [],
        }
    roots = []
    for _, _, sp in raw:
        node = nodes[sp.span_id]
        parent = by_id.get(sp.parent_span_id) if sp.parent_span_id else None
        if parent is not None:
            if parent.trace_id != sp.trace_id:
                node["trace"] = "DIFFERENT FROM PARENT"
            nodes[sp.parent_span_id]["children"].append(node)
            continue
        if not sp.parent_span_id:
            node["parent"] = "none"
        elif incoming and sp.parent_span_id.hex() == incoming[1]:
            node["parent"] = "incoming traceparent"
        else:
            node["parent"] = "unknown remote span"
        if incoming:
            node["trace"] = "incoming traceparent" if sp.trace_id.hex() == incoming[0] else "new trace"
        roots.append(node)

    def sort_tree(ns):
        for n in ns:
            sort_tree(n["children"])
        ns.sort(key=lambda n: canon({k: v for k, v in n.items() if k != "children"}))
    sort_tree(roots)
    return roots, {sp.span_id: sp.name for _, _, sp in raw}


def normalize_logs(items, port, span_names):
    out = []
    for _, _, signal_name, msg in items:
        if signal_name != "logs":
            continue
        for rl in msg.resource_logs:
            svc = service_name(rl.resource)
            for sl in rl.scope_logs:
                for rec in sl.log_records:
                    if rec.span_id:
                        span = span_names.get(rec.span_id, "<span not exported in this case>")
                    else:
                        span = None
                    out.append((rec.time_unix_nano or rec.observed_time_unix_nano, {
                        "scope": sl.scope.name,
                        "service.name": svc,
                        "severity_number": logs_pb2.SeverityNumber.Name(rec.severity_number),
                        "severity_text": rec.severity_text,
                        "body": any_value(rec.body),
                        "attributes": attrs(rec.attributes, port),
                        "event_name": rec.event_name,
                        "span": span,
                    }))
    out.sort(key=lambda x: (x[0], canon(x[1])))
    return [x[1] for x in out]


TEMPORALITY = {0: "AGGREGATION_TEMPORALITY_UNSPECIFIED", 1: "AGGREGATION_TEMPORALITY_DELTA",
               2: "AGGREGATION_TEMPORALITY_CUMULATIVE"}


class MetricTotals:
    """Folds OTLP metric exports into one running total per series.

    Cumulative points replace the total, delta points add to it, so the
    per-case change is comparable whichever temporality a port exports
    (the temporality itself is part of the series and is compared).
    """

    def __init__(self):
        self.totals = {}
        self.seen_seq = 0

    def feed(self, items):
        for seq, _, signal_name, msg in items:
            if seq <= self.seen_seq:
                continue
            self.seen_seq = seq
            if signal_name != "metrics":
                continue
            for rm in msg.resource_metrics:
                svc = service_name(rm.resource)
                for sm in rm.scope_metrics:
                    for m in sm.metrics:
                        self._metric(svc, sm.scope.name, m)

    def _metric(self, svc, scope, m):
        kind = m.WhichOneof("data")
        if kind is None:
            return
        data = getattr(m, kind)
        temporality = TEMPORALITY.get(getattr(data, "aggregation_temporality", 0), "?")
        monotonic = getattr(data, "is_monotonic", None)
        for p in data.data_points:
            if kind in ("sum", "gauge"):
                vk = p.WhichOneof("value")
                value = ["int", p.as_int] if vk == "as_int" else ["double", p.as_double]
            else:
                value = ["histogram", [p.count, p.sum]]
            key = canon({"service.name": svc, "scope": scope, "name": m.name, "unit": m.unit,
                         "description": m.description, "type": kind, "temporality": temporality,
                         "monotonic": monotonic, "attributes": attrs(p.attributes)})
            prev = self.totals.get(key)
            if prev is not None and temporality == "AGGREGATION_TEMPORALITY_DELTA" and kind != "gauge":
                value = add_values(prev, value)
            self.totals[key] = value

    def snapshot(self):
        return dict(self.totals)


def add_values(a, b):
    if a[0] == "histogram":
        return ["histogram", [a[1][0] + b[1][0], a[1][1] + b[1][1]]]
    kind = "int" if a[0] == b[0] == "int" else "double"
    return [kind, a[1] + b[1]]


def metric_delta(before, after):
    out = []
    for key, value in sorted(after.items()):
        prev = before.get(key)
        if prev is None:
            delta = value
        elif value == prev:
            continue
        elif value[0] in ("int", "double") and prev[0] in ("int", "double"):
            kind = "int" if value[0] == prev[0] == "int" else "double"
            delta = [kind, value[1] - prev[1]]
        else:
            delta = value
        series = json.loads(key)
        series["delta"] = delta
        out.append(series)
    return out


def metric_final(totals):
    out = []
    for key, value in sorted(totals.items()):
        series = json.loads(key)
        series["value"] = value
        out.append(series)
    return out


# --------------------------------------------------------------------------
# comparison

def diff(a, b, path="", out=None):
    """Structural diff. Values must match in type too (1 is not 1.0, "1" is not 1)."""
    out = [] if out is None else out
    if isinstance(a, dict) and isinstance(b, dict):
        for k in list(a.keys()) + [k for k in b.keys() if k not in a]:
            sub = "%s.%s" % (path, k) if path else str(k)
            if k not in a:
                out.append({"path": sub, "a": "<missing>", "b": b[k]})
            elif k not in b:
                out.append({"path": sub, "a": a[k], "b": "<missing>"})
            else:
                diff(a[k], b[k], sub, out)
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append({"path": path + ".length", "a": len(a), "b": len(b)})
        for i in range(max(len(a), len(b))):
            sub = "%s[%d]" % (path, i)
            if i >= len(a):
                out.append({"path": sub, "a": "<missing>", "b": b[i]})
            elif i >= len(b):
                out.append({"path": sub, "a": a[i], "b": "<missing>"})
            else:
                diff(a[i], b[i], sub, out)
    elif type(a) is not type(b) or a != b or (isinstance(a, float) and math.copysign(1, a) != math.copysign(1, b)):
        out.append({"path": path, "a": a, "b": b})
    return out


# --------------------------------------------------------------------------
# running

class Side:
    """One running service plus the cursors that attribute its output to cases."""

    def __init__(self, service):
        self.svc = service
        self.metrics = MetricTotals()
        self.seq = 0
        self.stdout_pos = 0
        self.before_metrics = {}

    def activity(self):
        items = self.svc.receiver.snapshot()
        self.metrics.feed(items)
        n_other = sum(1 for it in items if it[2] != "metrics")
        return (n_other, canon(self.metrics.snapshot()), self.svc.stdout_count())

    def begin(self):
        items = self.svc.receiver.snapshot()
        self.metrics.feed(items)
        self.seq = items[-1][0] if items else 0
        self.before_metrics = self.metrics.snapshot()
        self.stdout_pos = self.svc.stdout_count()

    def collect(self, case, resp):
        items = [it for it in self.svc.receiver.snapshot() if it[0] > self.seq]
        self.metrics.feed(items)
        port = self.svc.port
        spans, span_names = normalize_spans(items, port, incoming_traceparent(case))
        lines = self.svc.stdout_since(self.stdout_pos)
        self.stdout_pos += len(lines)
        return {
            "http": normalize_http(case, resp),
            "stdout": normalize_stdout(lines, port, strip_sizes=d8_applies(case, resp.get("status"))),
            "telemetry": {
                "spans": spans,
                "logs": normalize_logs(items, port, span_names),
                "metrics": metric_delta(self.before_metrics, self.metrics.snapshot()),
            },
        }


def settle(sides, args):
    """Wait until no side produced new spans, logs, metric values or stdout for quiet_ms."""
    start = time.monotonic()
    last = [s.activity() for s in sides]
    last_change = start
    while True:
        time.sleep(0.05)
        now = time.monotonic()
        cur = [s.activity() for s in sides]
        if cur != last:
            last, last_change = cur, now
        if now - start >= args.min_wait_ms / 1000 and now - last_change >= args.quiet_ms / 1000:
            return
        if now - start > args.max_wait_s:
            return


def parallel(fn, n):
    """Run fn(0..n-1) in threads; re-raise the first exception after all joined."""
    out, errors = [None] * n, [None] * n

    def run(i):
        try:
            out[i] = fn(i)
        except BaseException as exc:  # noqa: BLE001 - re-raised below
            errors[i] = exc
    threads = [threading.Thread(target=run, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for exc in errors:
        if exc is not None:
            if isinstance(exc, HarnessError):
                raise exc
            raise HarnessError("%s: %s" % (type(exc).__name__, exc))
    return out


def start_services(specs, args):
    services = [Service(label, spec, args) for label, spec in specs]
    errors = []
    try:
        for s in services:
            s.start()

        def wait(i):
            try:
                services[i].wait_ready(args.start_timeout)
            except HarnessError as exc:
                return str(exc)
            return None
        errors = [e for e in parallel(wait, len(services)) if e]
    except HarnessError as exc:
        errors.append(str(exc))
    if errors:
        for s in services:
            s.close()
        raise HarnessError("service failed to start:\n" + "\n".join(errors))
    return services


def run_http_cases(services, cases, args, log):
    sides = [Side(s) for s in services]
    results = []
    settle(sides, args)
    start_obs = []
    for side in sides:
        lines = side.svc.stdout_since(0)
        side.stdout_pos = len(lines)
        start_obs.append({"stdout": normalize_stdout(lines, side.svc.port)})
    results.append(("service-start", ["service"], start_obs))
    request_errors = []
    for case in cases:
        for side in sides:
            side.begin()
        resps = parallel(lambda i: send_request(sides[i].svc.port, case, args.request_timeout), len(sides))
        settle(sides, args)
        for i, side in enumerate(sides):
            if side.svc.proc.poll() is not None:
                raise HarnessError("%s (%s) died during case %s with exit code %s. stderr tail:\n%s"
                                   % (side.svc.label, side.svc.spec, case["name"], side.svc.proc.returncode,
                                      side.svc.stderr_tail()))
            if "error" in resps[i]:
                request_errors.append("%s (%s) gave no HTTP response in case %s: %s"
                                      % (side.svc.label, side.svc.spec, case["name"], resps[i]["error"]))
        obs = [side.collect(case, resps[i]) for i, side in enumerate(sides)]
        results.append((case["name"], case["tags"], obs))
        log("  ran %s" % case["name"])
    codes = parallel(lambda i: sides[i].svc.stop(), len(sides))
    time.sleep(0.2)
    stop_obs = []
    for i, side in enumerate(sides):
        lines = side.svc.stdout_since(side.stdout_pos)
        stop_obs.append({"exit_code_after_sigterm": codes[i],
                         "stdout": normalize_stdout(lines, side.svc.port)})
    results.append(("service-stop", ["service"], stop_obs))
    receiver_errors = ["%s: %s" % (s.label, e) for s in services for e in s.receiver.errors]
    totals = [metric_final(side.metrics.snapshot()) for side in sides]
    return results, totals, request_errors + receiver_errors


def run_startup_case(label, spec, case, args):
    svc = Service(label, spec, args, env_changes=case["startup"].get("env", {}),
                  log_name="%s-%s" % (label, case["name"]))
    try:
        svc.start()
        timeout = case["startup"].get("timeout_s", args.startup_case_timeout)
        if svc.wait_line("Listening on", timeout):
            time.sleep(args.quiet_ms / 1000)
        code = svc.stop()
        time.sleep(0.2)
        if svc.receiver.errors:
            raise HarnessError("%s: OTLP receiver errors in %s: %s" % (label, case["name"], svc.receiver.errors))
        return {"exit_code": code, "stdout": normalize_stdout(svc.stdout_since(0), svc.port)}
    finally:
        svc.close()


def run_startup_cases(specs, cases, args, log):
    results = []
    for case in cases:
        obs = parallel(lambda i: run_startup_case(specs[i][0], specs[i][1], case, args), len(specs))
        results.append((case["name"], case["tags"], obs))
        log("  ran %s" % case["name"])
    return results


def walk_spans(nodes):
    for n in nodes:
        yield n
        yield from walk_spans(n["children"])


def required_checks(results, totals):
    """The reference side must prove that its telemetry pipeline works (D1)."""
    spans, logs = [], []
    for _, _, obs in results:
        tel = obs[0].get("telemetry")
        if tel:
            spans += list(walk_spans(tel["spans"]))
            logs += tel["logs"]
    return {
        "SERVER span": any(s["kind"] == "SPAN_KIND_SERVER" for s in spans),
        "calculate-quote span": any(s["name"] == "calculate-quote" for s in spans),
        "'Calculated quote' log": any(l["body"] == ["string", "Calculated quote"] for l in logs),
        "'quotes' metric": any(m["name"] == "quotes" for m in totals),
    }


def missing_checks(checks, label):
    return ["%s produced no %s: its telemetry pipeline is broken, refusing to report a pass"
            % (label, name) for name, ok in checks.items() if not ok]


def execute(args, specs, cases, log):
    """Run the corpus against every spec. Returns (results, metric totals, errors)."""
    http_cases = [c for c in cases if "request" in c]
    startup_cases = [c for c in cases if "startup" in c]
    services = start_services(specs, args)
    try:
        log("services up: " + ", ".join("%s=%s (port %d)" % (s.label, s.spec, s.port) for s in services))
        results, totals, errors = run_http_cases(services, http_cases, args, log)
    finally:
        for s in services:
            s.close()
    results += run_startup_cases(specs, startup_cases, args, log)
    return results, totals, errors


def compare_results(pairs):
    cases, total = [], 0
    for name, tags, a_obs, b_obs in pairs:
        diffs = diff(a_obs, b_obs)
        total += len(diffs)
        cases.append({"name": name, "tags": tags, "ok": not diffs, "differences": diffs,
                      "a": a_obs, "b": b_obs})
    return cases, total


def short(v):
    s = json.dumps(v, ensure_ascii=False)
    return s if len(s) <= 160 else s[:157] + "..."


def write_report(path, report):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, ensure_ascii=False)
        fh.write("\n")


def finish(args, report):
    errors = report["errors"]
    if args.report:
        write_report(args.report, report)
    for c in report["cases"]:
        if not c["ok"]:
            print("FAIL %s (%d differences)" % (c["name"], len(c["differences"])))
            for d in c["differences"][:10]:
                print("     %s: A=%s B=%s" % (d["path"], short(d["a"]), short(d["b"])))
    for e in errors:
        print("ERROR: %s" % e)
    n_fail = sum(1 for c in report["cases"] if not c["ok"])
    print("%s vs %s: %d cases compared, %d differ, %d differences, %d errors"
          % (report["a"], report["b"], len(report["cases"]), n_fail, report["difference_count"], len(errors)))
    if errors:
        return 2
    return 0 if report["difference_count"] == 0 else 1


def diff_run(args, cases, log):
    specs = [("a", args.a), ("b", args.b)]
    results, totals, errors = execute(args, specs, cases, log)
    pairs = [(n, t, o[0], o[1]) for n, t, o in results]
    pairs.append(("metrics-final", ["service"], {"metrics": totals[0]}, {"metrics": totals[1]}))
    report_cases, total = compare_results(pairs)
    checks = required_checks(results, totals[0])
    errors = errors + missing_checks(checks, "side A (%s)" % args.a)
    report = {"a": args.a, "b": args.b, "mode": "diff", "ok": total == 0 and not errors,
              "difference_count": total, "errors": errors, "required_checks_side_a": checks,
              "cases": report_cases}
    return finish(args, report)


def ipv6_available():
    try:
        s = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        s.bind(("::", 0))
        s.close()
        return True
    except OSError:
        return False


def golden_path(name):
    return os.path.join(GOLDEN_DIR, name + ".json")


def is_full_corpus(args):
    return not (args.cases or args.tags or args.no_startup)


def record_golden(args, cases, log):
    spec = args.record_golden
    results, totals, errors = execute(args, [("a", spec)], cases, log)
    errors += missing_checks(required_checks(results, totals[0]), spec)
    if errors:
        raise HarnessError("not recording golden: " + "; ".join(errors))
    by_name = {c["name"]: c for c in cases}
    os.makedirs(GOLDEN_DIR, exist_ok=True)
    if is_full_corpus(args):
        for old in glob.glob(os.path.join(GOLDEN_DIR, "*.json")):
            os.remove(old)
        results.append(("metrics-final", ["service"], [{"metrics": totals[0]}]))
    for name, tags, obs in results:
        rec = {"case": name, "tags": tags, "recorded_from": spec}
        case = by_name.get(name)
        if case is not None:
            rec["file"] = case["file"]
            rec["description"] = case.get("description", "")
            rec["request" if "request" in case else "startup"] = case.get("request", case.get("startup"))
        rec["observation"] = obs[0]
        with open(golden_path(name), "w", encoding="utf-8") as fh:
            json.dump(rec, fh, indent=2, ensure_ascii=False)
            fh.write("\n")
    print("recorded %d golden files from %s into %s" % (len(results), spec, os.path.relpath(GOLDEN_DIR, REPO)))
    return 0


def check_golden(args, cases, log):
    spec = args.check_golden
    results, totals, errors = execute(args, [("a", spec)], cases, log)
    if is_full_corpus(args):
        results.append(("metrics-final", ["service"], [{"metrics": totals[0]}]))
    pairs, skipped = [], []
    for name, tags, obs in results:
        if "env-bound-ipv6" in tags and ipv6_available():
            # golden was recorded on a host without IPv6 (bind of [::] fails there)
            skipped.append(name)
            continue
        path = golden_path(name)
        if not os.path.exists(path):
            errors.append("no golden file %s (run --record-golden php)" % os.path.relpath(path, REPO))
            continue
        with open(path, encoding="utf-8") as fh:
            gold = json.load(fh)["observation"]
        pairs.append((name, tags, gold, obs[0]))  # A = golden (PHP), B = service under test
    report_cases, total = compare_results(pairs)
    errors += missing_checks(required_checks(results, totals[0]), spec)
    report = {"a": "golden", "b": spec, "mode": "check-golden", "ok": total == 0 and not errors,
              "difference_count": total, "errors": errors, "skipped_env_bound": skipped,
              "cases": report_cases}
    if skipped:
        print("skipped (golden is environment-bound, this host has IPv6): " + ", ".join(skipped))
    return finish(args, report)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--a", help="side A (reference): php, go, kotlin or a command line")
    p.add_argument("--b", help="side B (candidate): php, go, kotlin or a command line")
    p.add_argument("--report", help="write the JSON report to this path")
    p.add_argument("--list-cases", action="store_true", help="print every case with its [tags]")
    p.add_argument("--check-golden", metavar="SVC", help="replay the corpus against SVC and compare with parity/golden")
    p.add_argument("--record-golden", metavar="SVC", help="replay the corpus against SVC and rewrite parity/golden")
    p.add_argument("--cases", help="comma-separated case names to run (default: all)")
    p.add_argument("--tags", help="comma-separated tags; run only cases having any of them")
    p.add_argument("--no-startup", action="store_true", help="skip the env-startup cases")
    p.add_argument("--start-timeout", type=float, default=900,
                   help="seconds a service may take to listen (the first PHP start builds ext-opentelemetry)")
    p.add_argument("--startup-case-timeout", type=float, default=60)
    p.add_argument("--request-timeout", type=float, default=15)
    p.add_argument("--flush-ms", type=int, default=100, help="OTEL_BSP_SCHEDULE_DELAY and OTEL_BLRP_SCHEDULE_DELAY")
    p.add_argument("--metric-interval-ms", type=int, default=250, help="OTEL_METRIC_EXPORT_INTERVAL")
    p.add_argument("--quiet-ms", type=int, default=800,
                   help="a case ends once no side produced telemetry or stdout for this long")
    p.add_argument("--min-wait-ms", type=int, default=400)
    p.add_argument("--max-wait-s", type=float, default=20)
    p.add_argument("-q", "--quiet", action="store_true", help="no progress lines on stderr")
    args = p.parse_args(argv)

    def log(msg):
        if not args.quiet:
            print(msg, file=sys.stderr, flush=True)

    try:
        cases = load_cases()
        if args.list_cases:
            for c in cases:
                print("%s %s" % (c["name"], " ".join("[%s]" % t for t in c["tags"])))
            return 0
        names = [n for n in (args.cases or "").split(",") if n]
        tags = [t for t in (args.tags or "").split(",") if t]
        cases = select_cases(cases, names, tags, args.no_startup)
        if args.record_golden:
            return record_golden(args, cases, log)
        if args.check_golden:
            return check_golden(args, cases, log)
        if not args.a or not args.b:
            p.error("--a and --b are required (or --list-cases / --check-golden / --record-golden)")
        return diff_run(args, cases, log)
    except HarnessError as exc:
        print("HARNESS ERROR: %s" % exc, file=sys.stderr)
        print("HARNESS ERROR: %s" % str(exc).splitlines()[0])
        if args.report:
            write_report(args.report, {"a": args.a or "golden", "b": args.b or args.check_golden,
                                       "ok": False, "difference_count": None,
                                       "errors": [str(exc)], "cases": []})
        return 2


if __name__ == "__main__":
    sys.exit(main())
