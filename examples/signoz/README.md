# SigNoz integration proof of concept

This Go CLI wraps the existing Raft KV client and exports one OTLP/HTTP JSON span per invocation. It records end-to-end CLI latency (including process startup), operation label, and exit status. It deliberately excludes keys, values, and command arguments from telemetry. It is not server-side distributed tracing and does not expose individual retries, election events or fsync latency.

## Run

From the repository root, build kvctl using the existing instructions. Start the Raft cluster and a SigNoz collector with OTLP HTTP enabled. Then run:

```sh
GO111MODULE=off go build -o /tmp/rafttrace ./examples/signoz/rafttrace
/tmp/rafttrace -bin ./bin/kvctl -op put -- put hello world
/tmp/rafttrace -bin ./bin/kvctl -op get -- get hello
```

Use `-endpoint https://ingest.<region>.signoz.cloud:443` with your actual region-specific endpoint and set `SIGNOZ_INGESTION_KEY` in the environment for cloud ingestion. Do not commit the key. The `-op` label must match the supplied kvctl arguments. The wrapper exits 3 if a successful command cannot export telemetry; a failed command takes precedence. The wrapper intentionally does not retry exports.

In SigNoz Traces, filter by service.name = raft-kv-client. Inspect operation duration and status. A successful collector response is not evidence that a trace is already indexed.

## Verification

```sh
GO111MODULE=off go test -race -v ./examples/signoz/rafttrace
```

Local mock-collector tests passed using Go 1.23.2: endpoint validation, payload structure, accepted response, 401, 429, partial rejection, malformed response and redirect. Live SigNoz ingestion, UI screenshots and cluster integration are not yet verified. The next step is a real 3-node cluster run, followed by native OpenTelemetry SDK instrumentation around client retries and Raft RPCs.

This is an independent integration prototype, not an upstream SigNoz contribution or a production exporter.
