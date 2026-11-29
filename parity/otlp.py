"""Minimal OTLP/HTTP protobuf receiver used by the parity harness (D5).

Every service under test exports traces, metrics and logs to one instance of
this receiver through the standard OTEL_EXPORTER_OTLP_* variables. The
receiver decodes each request and keeps the decoded messages with their
arrival time so run.py can attribute them to the case that was running.
"""
import gzip
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2

_SIGNALS = {
    "/v1/traces": ("traces", trace_service_pb2.ExportTraceServiceRequest,
                   trace_service_pb2.ExportTraceServiceResponse),
    "/v1/metrics": ("metrics", metrics_service_pb2.ExportMetricsServiceRequest,
                    metrics_service_pb2.ExportMetricsServiceResponse),
    "/v1/logs": ("logs", logs_service_pb2.ExportLogsServiceRequest,
                 logs_service_pb2.ExportLogsServiceResponse),
}


class Receiver:
    """Collects decoded OTLP export requests: list of (seq, arrival, signal, message)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.items = []
        self.errors = []
        self._seq = 0
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                entry = _SIGNALS.get(self.path.split("?")[0])
                if entry is None:
                    receiver._error("unexpected OTLP path %s" % self.path)
                    self._reply(404, b"")
                    return
                signal, req_cls, resp_cls = entry
                ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip()
                if ctype != "application/x-protobuf":
                    receiver._error("%s export with Content-Type %r (want application/x-protobuf)" % (signal, ctype))
                    self._reply(415, b"")
                    return
                try:
                    enc = (self.headers.get("Content-Encoding") or "").lower()
                    if enc == "gzip":
                        raw = gzip.decompress(raw)
                    elif enc == "deflate":
                        raw = zlib.decompress(raw)
                    msg = req_cls()
                    msg.ParseFromString(raw)
                except Exception as exc:  # noqa: BLE001 - reported, not swallowed
                    receiver._error("cannot decode %s export: %r" % (signal, exc))
                    self._reply(400, b"")
                    return
                receiver._add(signal, msg)
                self._reply(200, resp_cls().SerializeToString())

            def _reply(self, code, body):
                self.send_response(code)
                self.send_header("Content-Type", "application/x-protobuf")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.endpoint = "http://127.0.0.1:%d" % self.port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def _add(self, signal, msg):
        with self.lock:
            self._seq += 1
            self.items.append((self._seq, time.monotonic(), signal, msg))

    def _error(self, text):
        with self.lock:
            self.errors.append(text)

    def snapshot(self):
        with self.lock:
            return list(self.items)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
