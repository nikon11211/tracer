<p align="center">
  <h1 align="center">Tracer — Distributed Tracing Library for Go</h1>
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/nikon11211/tracer">
    <img src="https://pkg.go.dev/badge/github.com/nikon11211/tracer.svg" alt="Go Reference"/>
  </a>
  <a href="https://goreportcard.com/report/github.com/nikon11211/tracer">
    <img src="https://goreportcard.com/badge/github.com/nikon11211/tracer" alt="Go Report Card"/>
  </a>
  <a href="https://github.com/nikon11211/tracer/actions/workflows/test.yaml">
    <img src="https://github.com/nikon11211/tracer/actions/workflows/test.yaml/badge.svg" alt="Tests"/>
  </a>
  <a href="https://codecov.io/gh/nikon11211/tracer">
    <img src="https://codecov.io/gh/nikon11211/tracer/branch/main/graph/badge.svg" alt="Coverage"/>
  </a>
  <a href="https://sonarcloud.io/summary/overall?id=nikon11211_tracer">
    <img src="https://sonarcloud.io/api/project_badges/measure?project=nikon11211_tracer&metric=coverage" alt="SonarCloud Coverage"/>
  </a>
  <a href="https://opensource.org/licenses/MIT">
    <img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="License: MIT"/>
  </a>
  <a href="https://golang.org/">
    <img src="https://img.shields.io/badge/Go-%3E%3D%201.26-blue" alt="Go Version"/>
  </a>
</p>

<p align="center">
  <b>OpenTelemetry spans → Jaeger-style JSON → Kafka</b><br/>
  <i>W3C traceparent • B3 propagation • request-id propagation • flattened span serialization</i>
</p>

---

## ✨ Overview

Sending OpenTelemetry spans to a collector usually means running another
service in your infrastructure. This library skips that hop: it exports
spans **directly to a Kafka topic** in **Zipkin's flat (v1) JSON format**
(also known as Jaeger-style), so it can be consumed as-is by collectors
that speak Zipkin — e.g. the OpenTelemetry Collector's Zipkin receiver.

It builds on the OpenTelemetry SDK, so every instrumentation in the OTel
ecosystem (GORM, gRPC, HTTP, franz-go, …) works out of the box —
you only swap the exporter:

- a **`Tracer`** that owns a franz-go Kafka producer and the service
  identity (name, IP, namespace, pod),
- a **`TraceAdapter`** that implements
  `go.opentelemetry.io/otel/sdk/trace.SpanExporter`, converting OTel spans
  into the library's flattened JSON format,
- a **`Span`** model with B3 tags, annotations and a flat serialization
  ready for the collector.

It is dependency-light (franz-go + the OpenTelemetry SDK), has **zero
corporate dependencies**, and ships with **100% statement test coverage** —
no test ever touches a real Kafka broker.

---

## 🎯 Features

| | |
|---|---|
| **OTel → Zipkin flat format over Kafka** | `TraceAdapter` implements the OTel `SpanExporter` interface and produces converted spans to the configured topic synchronously |
| **W3C traceparent** | every converted span carries a `00-<trace-id>-<span-id>-01` `traceparent` tag for interop with propagators |
| **Request-id propagation** | `AddRequestIDToSpan` attaches `X-Request-Id` to the span from the current context; `ExtractTraceContext` reads trace/span IDs back out |
| **Span serialization** | `Span.SerializeFlattened` produces Zipkin's flat collector format: endpoints hoisted into `localServiceName` / `local_ipv4` / `remote_port`…, tags prefixed with `tag_`, annotations as a JSON string |
| **B3 propagation** | `x-b3-traceid`, `x-b3-spanid`, `x-b3-parentspanid` tags managed by `SetTraceID` / `SetSpanID` / `SetParentSpanID` |
| **Remote endpoint extraction** | CLIENT spans get their remote endpoint from current OTel conventions (`server.address`, `server.port`, `client.address`) with legacy `net.*` / `db.*` / `rpc.*` fallbacks |
| **ID generation** | random 16-hex span IDs and RFC 4122 v4 UUID trace IDs, plus `ToHex` for dash-less trace IDs |
| **Sentinel errors** | all failure modes match with `errors.Is` against exported sentinels |

---

## 📦 Installation

```bash
go get github.com/nikon11211/tracer
```

## 🚀 Quick Start

```go
package main

import (
	"context"
	"log"

	"github.com/nikon11211/tracer"
	"go.opentelemetry.io/otel"
	traceSDK "go.opentelemetry.io/otel/sdk/trace"
)

func main() {
	t, err := tracer.NewTracer(&tracer.Config{
		ServiceName: "my-service",
		ServiceIP:   "10.0.0.1",
		Namespace:   "production",
		PodName:     "my-service-123",
		Brokers:     []string{"localhost:9092"},
		Topic:       "traces",
	})
	if err != nil {
		log.Fatalf("failed to create tracer: %v", err)
	}
	defer func() { _ = t.Close() }()

	// Register the TraceAdapter as the global OTel span exporter.
	exporter := tracer.NewTraceAdapter(t)
	tp := traceSDK.NewTracerProvider(
		traceSDK.WithBatcher(exporter),
		traceSDK.WithSampler(traceSDK.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)

	// Every ended span is now exported to the Kafka topic.
	_, span := otel.Tracer("my-service").Start(context.Background(), "hello-world")
	span.End()
}
```

### Manual spans

When you are not wired into the OTel ecosystem, the `Tracer` can manage
spans directly:

```go
span := t.StartSpan(&tracer.Span{
	TraceID: t.GenerateTraceID(),
	ID:      t.GenerateSpanID(),
	Name:    "POST /api/v1/query",
	Kind:    "SERVER",
})
span.AddTag("http.method", "POST")
span.AddAnnotate("request.received")

dbSpan := t.StartSpan(&tracer.Span{
	TraceID:  span.TraceID,
	ID:       t.GenerateSpanID(),
	Name:     "database.query",
	Kind:     "CLIENT",
})
dbSpan.SetParentSpanID(span.ID)
dbSpan.AddTag("db.statement", "SELECT * FROM metrics")

t.FinishSpan(context.Background(), dbSpan) // async
t.FinishSpanSync(context.Background(), span) // sync
```

---

## 🔧 Configuration Reference

```go
type Config struct {
	Enable      bool     // informational; a Tracer exports unconditionally
	ServiceName string   // local endpoint service name (also "service.name" tag)
	ServiceIP   string   // local endpoint IPv4
	Namespace   string   // Kubernetes namespace ("namespace" tag)
	PodName     string   // Kubernetes pod name ("pod.name" tag)
	Brokers     []string // Kafka brokers in host:port form (required)
	Topic       string   // Kafka topic for serialized spans
}
```

### Tracer API

| Method | Description |
| ------ | ----------- |
| `NewTracer(cfg) (*Tracer, error)` | builds a franz-go producer for the configured brokers/topic |
| `StartSpan(tmpl) *Span` | creates a span from a template, filling local endpoint and B3 tags |
| `FinishSpan(ctx, span)` | finishes and produces the span asynchronously |
| `FinishSpanSync(ctx, span)` | finishes and produces the span synchronously |
| `GenerateSpanID() string` | random 16-hex span ID |
| `GenerateTraceID() string` | random RFC 4122 v4 UUID trace ID |
| `ToHex(uuid) (string, error)` | strips dashes from a UUID (32-hex) |
| `Close() error` / `Shutdown(ctx) error` | closes the underlying producer; later produces fail with `ErrClosed` |

### TraceAdapter

`NewTraceAdapter(t *Tracer)` returns an object implementing
`go.opentelemetry.io/otel/sdk/trace.SpanExporter`
(`ExportSpans(ctx, []trace.ReadOnlySpan) error` and
`Shutdown(ctx) error`). `ExportSpans` converts every span — setting
`traceparent`, B3 parent, remote endpoint for CLIENT spans, `error` tags,
`otel.status_*` tags and a `duration_ms` tag — and produces it synchronously
to the topic.

### Errors

| Sentinel error    | Raised when                                            |
| ----------------- | ------------------------------------------------------ |
| `ErrNilConfig`    | `NewTracer(nil, ...)` is called                        |
| `ErrCreateClient` | the kgo producer could not be created (bad broker)     |
| `ErrNilProducer`  | `ExportSpans` on an adapter without a Tracer           |
| `ErrClosed`       | producing through a closed `Tracer`                    |
| `ErrInvalidTraceID` | `ToHex` got a non-32-hex input                       |

---

## 📄 Span Format

Every OTel span is converted into a **Zipkin flat (v1) JSON** span — the
flattened shape Zipkin's ecosystem (e.g. the OpenTelemetry Collector Zipkin
receiver) expects: endpoints hoisted into `localServiceName` / `local_ipv4` /
`remote_port`…, tags prefixed with `tag_`, annotations as a JSON string.
`Span.SerializeFlattened` produces the flat JSON consumed by
Collector Telemetry format:

```json
{
  "id": "1234567890abcdef",
  "traceId": "550e8400e29b41d4a716446655440000",
  "name": "database.query",
  "timestamp": 1700000000000,
  "duration": 50,
  "kind": "CLIENT",
  "parentId": "ee1797c32dbbadf2",
  "localServiceName": "my-service",
  "local_ipv4": "10.0.0.1",
  "remoteServiceName": "users-db",
  "remote_ipv4": "192.168.1.10",
  "remote_port": 5432,
  "annotations": "[{\"value\":\"db.query.start\",\"timestamp\":1700000000000}]",
  "tag_db.statement": "SELECT * FROM users",
  "tag_x-b3-traceid": "550e8400e29b41d4a716446655440000",
  "tag_x-b3-sampled": "1"
}
```

Span kinds: `SERVER`, `CLIENT`, `PRODUCER`, `CONSUMER`, `INTERNAL`.

---

## 🧪 Testing

The library has **100.0% statement coverage** (race-enabled, atomic cover
mode) with no external services — the franz-go producer is hidden behind a
small `spanProducer` interface that unit tests replace with an in-memory
mock.

```bash
```bash
# Run all tests
go test ./...

# Run with race detection and coverage (excluding examples)
go test -race -coverprofile=coverage.txt -covermode=atomic $(go list ./... | grep -v /examples)
go tool cover -func=coverage.txt | tail -3

# Run benchmarks
go test -bench=. -benchmem -run '^$' .
```

| Benchmark                            | What it measures                     |
|--------------------------------------|--------------------------------------|
| `BenchmarkTracer_StartSpan`         | Span creation from a template         |
| `BenchmarkTracer_FinishSpanSync`     | Sync produce of a finished span       |
| `BenchmarkTracer_GenerateSpanID`     | Random span-ID generation             |
| `BenchmarkTracer_GenerateTraceID`    | UUID v4 trace-ID generation           |
| `BenchmarkSpan_AddTag`               | Tag mutation on a span                |
| `BenchmarkSpan_Serialize`            | Flat Jaeger-style serialization       |
| `BenchmarkTraceAdapter_Convert`      | OTel span → internal Span conversion  |
| `BenchmarkTraceAdapter_AttributeToString` | Attribute value stringification  |
| `BenchmarkSpanToRecord`              | Full flattened record construction    |

Coverage includes: span conversion for every kind and attribute type,
remote endpoint extraction from current and legacy conventions, W3C
traceparent and parent-span tagging, events/status/error handling, flattened
serialization edge cases (empty values, B3 placeholders, IPv6, ports),
produce failures, closed-tracer behavior and config validation errors.

## 🤝 Contributing

We welcome contributions! Here's how you can help:

1. **Fork** the repository
2. **Create** a feature branch (`git checkout -b feature/amazing-feature`)
3. **Commit** your changes (`git commit -m 'Add amazing feature'`)
4. **Push** to the branch (`git push origin feature/amazing-feature`)
5. **Open** a Pull Request

Keep tests deterministic and preserve the 100% coverage gate.

## 📄 License

MIT License - see [LICENSE](LICENSE) for details.

## 🌟 Show Your Support

Give a ⭐️ if this project helped you! Share it with your team to make their
distributed tracing setups simpler too.

## 🙏 Acknowledgments

- [twmb/franz-go](https://github.com/twmb/franz-go) - Kafka client
- [OpenTelemetry Go](https://github.com/open-telemetry/opentelemetry-go) - tracing SDK

---

<p align="center">
  <b>Made with ❤️ for the Go community</b><br/>
  <sub>Built for observability, designed for production</sub>
</p>
