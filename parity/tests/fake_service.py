#!/usr/bin/env python3
"""Fake of the PHP quote service, used to self-test parity/run.py.

Started by run.py as a command line. Listens on 0.0.0.0:$QUOTE_PORT, answers
POST /getquote like the PHP service and exports the same traces, logs and
metrics over OTLP/HTTP protobuf (OTEL_EXPORTER_OTLP_ENDPOINT).

FAKE_MUTATION (unset = faithful) changes exactly one observable thing on
/getquote responses:

  status           HTTP status 201 instead of 200
  header           Server: ReactPHP/2 instead of ReactPHP/1
  body             last byte of the body changes (26.97 -> 26.98)
  stdout           the access line reports another size
  span_name        calculate-quote span is named calculate-quotes
  span_kind        calculate-quote span is a CLIENT span
  attr_value       cost.total attribute of calculate-quote is 0.01 higher
  attr_type        items_count is sent as double instead of int
  attr_type_string items_count is sent as string instead of int
  event            event "Calculating quote" is renamed
  event_drop       event "Calculating quote" is not emitted
  log_body         log body is "Calculated quotes"
  metric_value     the quotes counter adds 2 instead of 1
  no_server_span   no SERVER span is exported (all spans are INTERNAL), for
                   every request
"""
import json
import os
import signal
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from opentelemetry.proto.common.v1 import common_pb2
from opentelemetry.proto.logs.v1 import logs_pb2
from opentelemetry.proto.metrics.v1 import metrics_pb2
from opentelemetry.proto.resource.v1 import resource_pb2
from opentelemetry.proto.trace.v1 import trace_pb2

MUTATION = os.environ.get("FAKE_MUTATION", "")
PORT = int(os.environ["QUOTE_PORT"])
ENDPOINT = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318").rstrip("/")
SERVICE_NAME = os.environ.get("OTEL_SERVICE_NAME", "quote")
ACCESS_TIME = "2026-01-01 00:00:00+00:00"

LOCK = threading.Lock()
COUNTS = {}      # number_of_items -> cumulative counter value
START_NANO = time.time_ns()
COUNTER = [0]    # id generator


def kv(key, value):
    v = common_pb2.AnyValue()
    if isinstance(value, bool):
        v.bool_value = value
    elif isinstance(value, int):
        v.int_value = value
    elif isinstance(value, float):
        v.double_value = value
    else:
        v.string_value = str(value)
    return common_pb2.KeyValue(key=key, value=v)


def resource():
    return resource_pb2.Resource(attributes=[kv("service.name", SERVICE_NAME)])


def scope(name):
    return common_pb2.InstrumentationScope(name=name)


def post(path, message):
    req = urllib.request.Request(ENDPOINT + path, data=message.SerializeToString(), method="POST",
                                 headers={"Content-Type": "application/x-protobuf"})
    try:
        urllib.request.urlopen(req, timeout=5).read()
    except Exception as exc:  # noqa: BLE001
        print("fake_service: export to %s failed: %r" % (path, exc), file=sys.stderr, flush=True)


def next_id(n):
    COUNTER[0] += 1
    return COUNTER[0].to_bytes(n, "big")


def export_traces(method, path, quote):
    """quote is None (no calculation) or (items, total)."""
    now = time.time_ns()
    trace_id = next_id(16)
    server_id = next_id(8)
    server_kind = trace_pb2.Span.SPAN_KIND_INTERNAL if MUTATION == "no_server_span" \
        else trace_pb2.Span.SPAN_KIND_SERVER
    name = "%s %s" % (method, path) if quote else method
    server = trace_pb2.Span(trace_id=trace_id, span_id=server_id, name=name, kind=server_kind,
                            start_time_unix_nano=now, end_time_unix_nano=now + 1000,
                            attributes=[kv("http.request.method", method), kv("url.path", path)])
    if not quote:
        server.status.code = trace_pb2.Status.STATUS_CODE_ERROR
    spans = [server]
    calc_id = None
    if quote:
        items, total = quote
        calc_id = next_id(8)
        cost = total + 0.01 if MUTATION == "attr_value" else total
        count = kv("demo.shipping.quote.items_count", items)
        if MUTATION == "attr_type":
            count = kv("demo.shipping.quote.items_count", float(items))
        elif MUTATION == "attr_type_string":
            count = kv("demo.shipping.quote.items_count", str(items))
        events = [("Calculating quote", now + 100), ("Quote calculated, returning its value", now + 200)]
        if MUTATION == "event":
            events[0] = ("Calculating quotes", now + 100)
        elif MUTATION == "event_drop":
            events = events[1:]
        calc = trace_pb2.Span(
            trace_id=trace_id, span_id=calc_id, parent_span_id=server_id, name="calculate-quote",
            kind=trace_pb2.Span.SPAN_KIND_CLIENT if MUTATION == "span_kind" else trace_pb2.Span.SPAN_KIND_INTERNAL,
            start_time_unix_nano=now + 50, end_time_unix_nano=now + 500,
            attributes=[count, kv("demo.shipping.quote.cost.total", cost)],
            events=[trace_pb2.Span.Event(name=n, time_unix_nano=t) for n, t in events])
        if MUTATION == "span_name":
            calc.name = "calculate-quotes"
        spans.append(calc)
    # the SERVER span is exported by a different scope than the manual span
    by_scope = [("io.opentelemetry.contrib.php.slim", [server])]
    if quote:
        by_scope.append(("manual-instrumentation", [spans[1]]))
    msg = trace_service_pb2.ExportTraceServiceRequest(resource_spans=[trace_pb2.ResourceSpans(
        resource=resource(),
        scope_spans=[trace_pb2.ScopeSpans(scope=scope(n), spans=s) for n, s in by_scope])])
    post("/v1/traces", msg)
    return trace_id, calc_id


def export_log(trace_id, span_id, total):
    body = "Calculated quotes" if MUTATION == "log_body" else "Calculated quote"
    rec = logs_pb2.LogRecord(time_unix_nano=time.time_ns(), severity_number=logs_pb2.SEVERITY_NUMBER_INFO,
                             severity_text="INFO", trace_id=trace_id, span_id=span_id,
                             attributes=[kv("context.total", total)])
    rec.body.string_value = body
    post("/v1/logs", logs_service_pb2.ExportLogsServiceRequest(resource_logs=[logs_pb2.ResourceLogs(
        resource=resource(), scope_logs=[logs_pb2.ScopeLogs(scope=scope("slim-app"), log_records=[rec])])]))


def export_metrics():
    with LOCK:
        counts = dict(COUNTS)
    now = time.time_ns()
    points = [metrics_pb2.NumberDataPoint(attributes=[kv("number_of_items", n)], as_int=v,
                                          start_time_unix_nano=START_NANO, time_unix_nano=now)
              for n, v in sorted(counts.items())]
    metric = metrics_pb2.Metric(name="quotes", unit="quotes", description="number of quotes calculated",
                                sum=metrics_pb2.Sum(
                                    aggregation_temporality=metrics_pb2.AGGREGATION_TEMPORALITY_CUMULATIVE,
                                    is_monotonic=True, data_points=points))
    post("/v1/metrics", metrics_service_pb2.ExportMetricsServiceRequest(resource_metrics=[
        metrics_pb2.ResourceMetrics(resource=resource(), scope_metrics=[
            metrics_pb2.ScopeMetrics(scope=scope("quotes"), metrics=[metric])])]))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def version_string(self):
        return "ReactPHP/1"

    def handle_request(self):
        method = self.command
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        quote = None
        if method == "POST" and self.path == "/getquote":
            try:
                items = int(json.loads(raw)["numberOfItems"])
            except (ValueError, KeyError, TypeError):
                self.reply(400, "text/html", b"bad request", method)
                return
            total = round(8.99 * items, 2)
            quote = (items, total)
            status, headers, body = 200, [("Content-Type", "application/json")], json.dumps(total).encode()
            access_status, access_size = 200, len(body)
            if MUTATION == "status":
                status = 201
            elif MUTATION == "body":
                body = body[:-1] + bytes([body[-1] + 1])
            elif MUTATION == "stdout":
                access_size += 1
            self.reply(status, None, body, method, headers=headers, access=(access_status, access_size),
                       server="ReactPHP/2" if MUTATION == "header" else "ReactPHP/1")
        else:
            self.reply(404, "text/html", b"<html>Not found</html>", method)
        self.after_response(method, quote)

    def reply(self, status, ctype, body, method, headers=None, access=None, server="ReactPHP/1"):
        headers = headers if headers is not None else [("Content-Type", ctype)]
        self.send_response_only(status)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Server", server)
        self.send_header("Date", self.date_time_string())
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if method != "HEAD":
            self.wfile.write(body)
        self.wfile.flush()
        access_status, access_size = access or (status, len(body))
        print('[%s] "%s %s HTTP/1.1" %d %d ' % (ACCESS_TIME, method, self.path, access_status, access_size),
              flush=True)
        self.close_connection = True

    def after_response(self, method, quote):
        path = self.path.split("?")[0]
        if quote is None and MUTATION == "no_server_span":
            return
        trace_id, calc_id = export_traces(method, path, quote)
        if quote is None:
            return
        items, total = quote
        export_log(trace_id, calc_id, total)
        with LOCK:
            COUNTS[items] = COUNTS.get(items, 0) + (2 if MUTATION == "metric_value" else 1)
        export_metrics()


for _method in ("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"):
    setattr(Handler, "do_" + _method, Handler.handle_request)


def main():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    ThreadingHTTPServer.allow_reuse_address = True
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.daemon_threads = True
    print("Listening on: 0.0.0.0:%d" % PORT, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
