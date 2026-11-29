# Quote service parity harness

This is the differential test harness for the quote service migration. It replays one corpus of requests against
two implementations of the service, for example the PHP oracle (php/, left unchanged) and the Go or Kotlin port.
For each request it compares the HTTP response, the stdout line, and the OpenTelemetry output: spans, logs and
metrics. It exits 0 only when there are zero differences.

## What changed

- `parity/run.py` is the harness CLI.
- `parity/otlp.py` is an OTLP/HTTP protobuf stub receiver.
- `parity/cases/*.json` holds the corpus: 117 tagged cases, 110 HTTP and 7 startup.
- `parity/golden/` holds PHP's recorded, normalized behaviour for every case: 117 cases plus service-start,
  service-stop and metrics-final. Read these to see PHP's real behaviour.
- `parity/tests/` holds the self-tests: a fake service with one-difference mutations.
- `parity/requirements.txt` pins the Python dependencies.
- `scripts/start-php.sh`, `scripts/start-go.sh` and `scripts/start-kotlin.sh` implement the port contract below.
- php/ is not touched.

## Usage

```sh
pip3 install -r parity/requirements.txt          # opentelemetry-proto, protobuf, pytest (pinned)
python3 parity/run.py --list-cases               # "name [tag] [tag]" per case
python3 parity/run.py --a php --b go --report parity/out/php-go.json
python3 parity/run.py --check-golden go          # one service against parity/golden (PHP's recorded output)
python3 parity/run.py --record-golden php        # re-record parity/golden (only from PHP)
python3 -m pytest -q parity/tests                # harness self-tests
```

A service is `php`, `go` or `kotlin` (meaning `scripts/start-<name>.sh`), or any command line. The self-tests use
the command-line form. Useful options:

- `--cases a,b` runs only the named cases.
- `--tags t1,t2` runs only cases with any of those tags.
- `--no-startup` skips the startup cases.
- `--quiet-ms` sets how long a case waits for telemetry to stop arriving.
- `--start-timeout` sets how long a service may take to start. The first PHP start builds ext-opentelemetry.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | Zero differences. |
| 1 | At least one difference. Each one is printed and written to the report. |
| 2 | Harness or service error. This covers a service that does not start, a broken OTLP export, and side A (or the service under `--check-golden`) producing no SERVER span, no `calculate-quote` span, no `Calculated quote` log or no `quotes` metric. A run with exit code 2 is never a pass. A service that dies during the run, or gives no HTTP response to a case, also gives exit 2. The required checks run over the whole selected corpus, so a subset without any successful quote case, such as `--tags env-startup`, always exits 2. |

The report (`--report`) is JSON with these fields:

- `ok`, `difference_count` and `errors`.
- `required_checks_side_a`.
- `cases[]`, each with `name`, `tags`, `differences[]` (`{path, a, b}`) and the full normalized observation of
  each side (`a`, `b`).

Service stderr goes to `parity/out/logs/run-<pid>/`. `parity/out/` is gitignored.

### How a run works

1. Each side gets a free `QUOTE_PORT` and its own OTLP receiver. The receiver is configured only through standard
   variables (D5): `OTEL_SERVICE_NAME=quote`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf`,
   `OTEL_{TRACES,METRICS,LOGS}_EXPORTER=otlp`, `OTEL_BSP_SCHEDULE_DELAY=100`, `OTEL_BLRP_SCHEDULE_DELAY=100` and
   `OTEL_METRIC_EXPORT_INTERVAL=250`. Any other `OTEL_*`, `QUOTE_PORT` and `IPV6_ENABLED` in the caller's environment
   are removed.
2. Both services are started. The harness waits until they accept TCP connections, and fails if either one exits first.
3. Each HTTP case is sent to both sides at the same time, as a raw HTTP/1.1 request. Unless the case overrides them,
   the request carries `Host: quote:8090` (the demo's address), `Connection: close` and `Content-Length`. The harness
   then waits until neither side has produced new spans, logs, metric values or stdout for `--quiet-ms` (800 ms).
   Everything that arrived in that window belongs to the case.
4. Both services get SIGTERM. The exit code and any stdout printed on the way out are compared (`service-stop`).
5. Each startup case starts each side with a modified environment. The harness waits for a `Listening on` line or
   for the process to exit, then sends SIGTERM, and compares the exit code and stdout.
6. The final cumulative metric totals are compared (`metrics-final`).

## Normalization rules

These are the D4 rules with the D8 amendment. Anything not listed here is compared exactly, including its type.
The integer 1, the double 1.0 and the string "1" are three different values.

**HTTP**

- The status code is compared.
- Every response header is compared as a set of (name lower-cased, exact value) pairs, so header order is ignored.
  This includes `Server: ReactPHP/1`, `Content-Length`, `Connection` and `Allow`.
- The `Date` value is only checked to be a valid HTTP-date ending in `GMT`. It becomes `<valid HTTP-date>` or
  `<INVALID HTTP-date: ...>`.
- Body bytes are compared exactly. In the report a body is UTF-8 text, or base64 if it is not valid UTF-8.
- **D8:** for 404 and 405 responses, only the status, `Content-Type` and `Allow` are compared. The body and every
  other header, including `Content-Length`, are not compared, because the bodies are Slim debug pages with stack
  traces and vendor paths. The same applies to the two OPTIONS cases (`"error_page": true` in the case file),
  because Slim answers OPTIONS with **200** and the same 405 debug page.

**Stdout**

- Lines are compared exactly and in order, including PHP's trailing space after the access-log size.
- A leading `[Y-m-d H:i:sP]` timestamp becomes `[<timestamp>]`.
- The harness-chosen port becomes `{PORT}`. This includes the cut form PHP prints in stack-trace arguments, such as
  `'tcp://[::]:5412...'`.
- In a response that falls under D8, the size field of the access line becomes `<size>`, because it is the length
  of the body that is not compared.

**Spans**

These fields are compared:

- Name and kind (enum name, such as `SPAN_KIND_SERVER`).
- Instrumentation scope name.
- `service.name`.
- Status code and message.
- Attributes, as `[otlp-type, value]`.
- Events, in order, with their attributes.
- The number of links.
- Parent/child structure. The spans of a case are rebuilt into a tree, and siblings are sorted canonically.

How a root span is described:

- `parent` is `none`, `incoming traceparent` (the parent is the span ID from the request's `traceparent` header)
  or `unknown remote span`.
- When the case sends a `traceparent`, the root also records `trace`: `incoming traceparent` or `new trace`.
- A child whose trace ID differs from its parent's is flagged.

What is replaced or ignored:

- The value of `exception.stacktrace` becomes `<present>`. An empty stacktrace stays an empty string.
- A string attribute containing the harness-chosen port gets `{PORT}`.
- An integer `*.port` attribute equal to it gets `{PORT}`. With `Host: quote:8090` PHP reports `server.port` 8090,
  so this rule normally does not fire.
- Trace and span IDs, timestamps, durations, flags, and resource attributes other than `service.name` are ignored.

**Logs**

- These fields are compared: scope name, `service.name`, severity number and text, body (typed), attributes (typed),
  `event_name`, and the name of the span the record is correlated with. The span name is `null` if the record has no
  span context, or `<span not exported in this case>` if the span was not exported.
- Records are ordered by timestamp.

**Metrics**

- Every data point is folded into a running total per series. A series is identified by `service.name`, scope,
  name, unit, description, type, temporality, monotonicity and the typed attribute set. Cumulative points replace the
  total and delta points add to it.
- Each case compares the change in every series during the case.
- `metrics-final` compares the final totals.
- Temporality is part of the series, so a port that exports DELTA where PHP exports CUMULATIVE shows up as a difference.

**Startup cases**

- Only the exit code and stdout (normalized as above) are compared.

**Not compared:** stderr, the HTTP reason phrase, and timing.

## Port contract

D7, fixed by the start scripts in `scripts/`.

All three scripts:

- Run the service **in the foreground** and `exec` it, so SIGTERM reaches the service.
- Read `QUOTE_PORT`, `IPV6_ENABLED` and `OTEL_*` exactly as given and add **no new options**.
- Write every setup or build message to **stderr**, because stdout is compared.
- Exit non-zero, before listening, if the port does not exist.

Per script:

- **`scripts/start-php.sh`** is the oracle (D1, D3). It holds a flock, so two copies can start at once. It does this:
  1. Copies php/ (without vendor/) to `/var/www`, the production Dockerfile layout. This makes Slim error details and
     `code.file.path` attributes match production byte for byte.
  2. Runs `composer install --ignore-platform-reqs` from the pinned `composer.lock`.
  3. Builds ext-opentelemetry 1.5.0 with `phpize`. It takes the PECL tarball, or the same tag from GitHub when PECL
     is unreachable, as it was when this harness was built. The build is cached in `${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}`, keyed by the extension version and the PHP API version. The script needs php, phpize, make, a C compiler, composer, curl and flock.
  4. Runs `php -n` with the official image's extension set plus opentelemetry, so PHP's built-in ini defaults apply as
     in the production image: `display_errors` goes to stdout and `zend.exception_ignore_args=0`. It refuses to start
     if the extension does not load.
  5. Runs `exec php public/index.php` with `OTEL_PHP_AUTOLOAD_ENABLED=true`.
- **`scripts/start-go.sh`**: the Go module and main package are at `go/`. The script runs `go build .`, which writes
  `${QUOTE_PARITY_CACHE:-/var/cache/quote-parity}/go/quote` outside the git tree, then runs `exec` on it.
- **`scripts/start-kotlin.sh`**: the Gradle project is at `kotlin/` with `rootProject.name = "quote"`. The script
  runs `gradle -p kotlin installDist` and then `exec kotlin/build/install/quote/bin/quote`. The port must gitignore
  `kotlin/build/`.

To match PHP, a port must also:

- Answer SIGTERM with exit code 0.
- Print the same stdout: `Listening on: 0.0.0.0:<port>` and one access line per request.
- Produce the same span tree: a SERVER span named `POST /getquote` (or the bare method when no route matched), a
  `{closure}` INTERNAL child, and a `calculate-quote` grandchild.
- Emit the same attributes as PHP, including the literal `/var/www/vendor/...` values of `code.file.path`. See
  `parity/golden/valid-3.json`.
- Fail at startup the way PHP does. PHP's fatal-error text is part of the stdout comparison for the startup cases.

A port that finds a harness bug stops and reports it. Ports may not edit `parity/` or `scripts/`.

## PHP quirks

All of these were observed on PHP 8.3.6 by the harness and are recorded in `parity/golden/`. Ports must copy them.

| Area | What PHP does |
|---|---|
| json_encode of whole floats | Prints **no** fraction: `0`, `899`, `8990000000000000`. The plan assumed `"0.0"` and `"899.0"`, but there is no JSON_PRESERVE_ZERO_FRACTION. Telemetry still carries these values as **double**: `cost.total` 0.0 and the `context.total` log attribute. |
| json_encode exponent | Large totals print as `8.291811461132444e+19` (shortest round-trip, lower-case `e+`). |
| Missing `numberOfItems` | 200, body `0`. `calculate-quote` gets an `exception` event (InvalidArgumentException, "numberOfItems not provided"), no `items_count` or `cost.total` attributes, and no metric point. The log is still emitted with total 0.0. |
| Parsed body null or not an array | Applies to invalid JSON, top-level `3` / `"3"` / `true` / `null`, empty or whitespace body, text/plain, a missing Content-Type, and XML. The TypeError from array_key_exists is swallowed by `return` in `finally`. The result is 200 `0`, with only the "Calculating quote" event and **no** exception event. Slim's JSON parser returns null for non-array results, so there is no 500. |
| Top-level JSON list | `[3]` and `[{...}]` are arrays without the key, so they take the missing-field path and get an exception event. |
| intval on strings | `"3abc"` gives 3, `" 3"` gives 3, `"3 "` gives 3, `"1e3"` gives 1000, `"0x1A"` gives 0, `"012"` gives 12, `"+5"` gives 5, `"2.9"` gives 2, and `""` / `"abc"` give 0. Strings beyond int range (`"99999999999999999999"`, `"1e20"`) **saturate** to PHP_INT_MAX. |
| intval on floats, bools, null and arrays | Floats truncate toward zero (`2.9999` gives 2, `-2.5` gives -2). true gives 1. false, null and `[]` give 0. A non-empty array or object gives 1. |
| Out-of-range float to int | `9223372036854775808` (decoded as a float) gives **PHP_INT_MIN**. `1e20` and `99999999999999999999` give **7766279631452241920** (modular). [php85-risk] |
| Attribute types | `items_count` is always an OTLP **int** and `cost.total` is always a **double**. The metric attribute `number_of_items` is an int. |
| Negative counts | Not rejected: `-1` gives `-8.99`. |
| Body parsing | Form-urlencoded gives an array of strings, and `numberOfItems[]=3` gives intval(array), which is 1. multipart/form-data is parsed. `+json` media types and upper-case `APPLICATION/JSON` are parsed as JSON. Duplicate JSON keys keep the last value. |
| Routing | Only `POST /getquote` matches, and query strings are ignored. A trailing slash, `//getquote`, `/GETQUOTE` and extra segments give 404. Other methods on the route, including a lower-case `post`, give 405 with `Allow: POST`. HEAD gives 405 with an empty body. **OPTIONS gives 200** with the 405 page and `Allow: POST`. Header name casing is `Content-type` on error responses and `Content-Type` on success. |
| Error Content-Type by Accept | `application/json` and `+json` give application/json. `application/xml` gives application/xml. `text/xml` gives text/xml. `text/plain` gives text/plain. Anything else gives text/html. Slim ignores q-values: the first known type wins. |
| Error spans | The SERVER span is named by method only (`GET`), has status ERROR on 404 and 405, and has no children, no log and no metric. |
| SERVER span attributes | `http.request.body.size` is a **string** (`"19"`, `""`). `http.response.body.size` and `user_agent.original` are empty strings. `server.address`, `server.port` and `url.full` come from the Host header. The span also carries `code.*` attributes. |
| Span events | The route events "Received get quote request, processing it" and "Quote processed, response sent back" (with `demo.shipping.quote.cost.total`) are on the `{closure}` span, because that is `Span::getCurrent()`. |
| Log | Scope `slim-app`, INFO, body "Calculated quote", attributes `context` (kvlist `{total}`) **and** `context.total` (double), correlated with the `{closure}` span. |
| traceparent | A sampled parent is continued. An **unsampled** parent (`-00`) means no spans are exported, but the log and metric still are. A malformed header starts a new trace. |
| Access line | `[Y-m-d H:i:sP] "METHOD /path HTTP/1.1" STATUS SIZE ` with a trailing space and no query string. |
| Startup | `QUOTE_PORT` unset or empty: an uncaught InvalidArgumentException, the fatal error printed on **stdout** with `/var/www` paths, and exit 255. `IPV6_ENABLED=true` prints `Overwriting Localhost IP: [::]` and binds `[::]`. This sandbox has no IPv6, so it dies with exit 255 and a RuntimeException. `TRUE`, `1` and `false` behave like unset. After SIGTERM the exit code is 0. |

## Corpus

The corpus has 117 cases in `parity/cases/`. Each case has a name, one or more tags and a description. Run
`python3 parity/run.py --list-cases` to see them all.

Tags: valid, zero, negative, missing-field, string-numeric, float-input, bool-null-array, overflow, invalid-json,
non-object-json, empty-body, form-urlencoded, content-type, wrong-method, unknown-path, accept-negotiation,
traceparent, env-startup, php85-risk.

A request case may set `method`, `path`, `headers`, `body` (text) or `body_b64`, `omit_content_length` and
`error_page`. A startup case sets `startup.env`, where `null` unsets a variable and `{PORT}` is replaced by a free port.

## Not matched

These are the cases where PHP 8.5 (production) may differ from the 8.3 oracle (D2, D9). The ports follow 8.3.

| Case | 8.3 result | Risk |
|---|---|---|
| overflow-int-max-plus-1 | items_count -9223372036854775808, body `-8.291811461132444e+19` | 8.5 changed out-of-range float-to-int casts |
| overflow-1e20-float | items_count 7766279631452241920, body `6.981885388675566e+19` | same |
| overflow-big-literal | same as overflow-1e20-float | same |
| overflow-string-1e20 | items_count PHP_INT_MAX, body `8.291811461132444e+19` | string-to-int saturation path |
| large-1e15 | body `8990000000000000` | round() was rewritten in 8.4 (no pre-rounding) |
| large-123456789 | body `1109876533.11` | round() |
| round-noise-3333 | body `29963.67` | round() |
| zero-negative-float | body `0`, total 0.0 | sign of zero after round() |

Other known limits:

- The production image also loads ext-protobuf and runs as www-data. Neither changes the compared output.
- `startup-ipv6-true` records how PHP behaves on the host where the golden files were recorded, which has no IPv6. That case is tagged `env-bound-ipv6`, and `--check-golden` skips it, and lists it as skipped, on a host where `[::]` can be bound. `--a`/`--b` runs always compare it, because both sides run on the same host.

## Test results

Every command in the task's DONE list was run on this branch. Logs and reports are attached to the PR as evidence.

- `python3 -m pytest -q parity/tests`: 29 passed. The tests cover:
  - one test for each one-difference mutation: status, header, body byte, stdout line, span name, span kind,
    attribute value, attribute value type, event, log body and metric value;
  - a faithful baseline with zero differences;
  - side A with no SERVER span, which gives exit 2;
  - a service that fails to start, which gives exit 2;
  - unit tests of the normalizers.
- `python3 parity/run.py --a php --b php`: 120 comparisons (117 cases plus service-start, service-stop and
  metrics-final), 0 differences.
- `python3 parity/run.py --check-golden php`: 0 differences.
- `python3 parity/run.py --a php --b go`: exit 2, because the Go port does not exist yet (`go/go.mod` is missing).
