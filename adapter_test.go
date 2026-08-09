package tracer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	traceSDK "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

var benchmarkSink any

func TestTraceAdapter_ExportSpans_WithAllTypes(t *testing.T) {
	tests := []struct {
		name     string
		kind     trace.SpanKind
		expected string
	}{
		{"SpanKindInternal", trace.SpanKindInternal, "INTERNAL"},
		{"SpanKindServer", trace.SpanKindServer, "SERVER"},
		{"SpanKindClient", trace.SpanKindClient, "CLIENT"},
		{"SpanKindProducer", trace.SpanKindProducer, "PRODUCER"},
		{"SpanKindConsumer", trace.SpanKindConsumer, "CONSUMER"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockExporter := NewMockSpanExporter()
			tracerInstance := newTracerWithProducer(&Config{
				ServiceName: "test-service",
				ServiceIP:   "127.0.0.1",
				Namespace:   "test-namespace",
				PodName:     "test-pod",
			}, mockExporter)

			adapter := NewTraceAdapter(tracerInstance)
			span := createTestSpan(t, "test-operation", tt.kind)

			err := adapter.ExportSpans(context.Background(), []traceSDK.ReadOnlySpan{span})
			require.NoError(t, err)

			records := mockExporter.GetProducedRecords()
			assert.Len(t, records, 1)

			if len(records) > 0 {
				var resultSpan Span
				err := json.Unmarshal(records[0].Value, &resultSpan)
				require.NoError(t, err)

				assert.Equal(t, tt.expected, resultSpan.Kind)
			}
		})
	}
}

func TestTraceAdapter_ExportSpans_WithRemoteEndpoint(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}, mockExporter)

	adapter := NewTraceAdapter(tracerInstance)

	httpSpan := createSpanWithHTTPAttributes(t)
	dbSpan := createSpanWithDBAttributes(t)
	grpcSpan := createSpanWithGRPCAttributes(t)

	err := adapter.ExportSpans(context.Background(), []traceSDK.ReadOnlySpan{httpSpan, dbSpan, grpcSpan})
	require.NoError(t, err)

	records := mockExporter.GetProducedRecords()
	assert.Len(t, records, 3)

	for _, record := range records {
		var span Span
		err := json.Unmarshal(record.Value, &span)
		require.NoError(t, err)

		assert.NotEmpty(t, span.ID)
		assert.NotEmpty(t, span.TraceID)
		assert.NotEmpty(t, span.Name)
		assert.Greater(t, span.Timestamp, int64(0))
	}
}

func TestTraceAdapter_Shutdown(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}, mockExporter)

	adapter := NewTraceAdapter(tracerInstance)
	err := adapter.Shutdown(context.Background())
	assert.NoError(t, err)
}

func TestTraceAdapter_ExportMultipleSpans(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}, mockExporter)

	adapter := NewTraceAdapter(tracerInstance)

	spans := []traceSDK.ReadOnlySpan{
		createTestSpan(t, "span1", trace.SpanKindInternal),
		createTestSpan(t, "span2", trace.SpanKindServer),
		createTestSpan(t, "span3", trace.SpanKindClient),
	}

	err := adapter.ExportSpans(context.Background(), spans)
	require.NoError(t, err)

	records := mockExporter.GetProducedRecords()
	assert.Len(t, records, 3)
}

func TestTraceAdapter_ExportSpans_NoProducer(t *testing.T) {
	adapter := NewTraceAdapter(nil)

	err := adapter.ExportSpans(context.Background(), nil)
	require.ErrorIs(t, err, ErrNilProducer)
}

func TestTraceAdapter_ExportSpans_ProduceError(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	mockExporter.syncFunc = func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		results := make(kgo.ProduceResults, len(rs))
		for i, r := range rs {
			results[i] = kgo.ProduceResult{Record: r, Err: errors.New("produce failed")}
		}
		return results
	}
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}, mockExporter)

	adapter := NewTraceAdapter(tracerInstance)

	span := createTestSpan(t, "test-operation", trace.SpanKindInternal)
	err := adapter.ExportSpans(context.Background(), []traceSDK.ReadOnlySpan{span})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "produce failed")
}

func TestTraceAdapter_ExportSpans_StopsOnFirstError(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	callCount := 0
	mockExporter.syncFunc = func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		callCount++
		results := make(kgo.ProduceResults, len(rs))
		for i, r := range rs {
			results[i] = kgo.ProduceResult{Record: r, Err: errors.New("produce failed")}
		}
		return results
	}
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
	}, mockExporter)

	adapter := NewTraceAdapter(tracerInstance)

	spans := []traceSDK.ReadOnlySpan{
		createTestSpan(t, "span1", trace.SpanKindInternal),
		createTestSpan(t, "span2", trace.SpanKindServer),
	}
	err := adapter.ExportSpans(context.Background(), spans)
	require.Error(t, err)
	assert.Equal(t, 1, callCount)
}

func TestTraceAdapter_Convert_W3CTraceparent(t *testing.T) {
	adapter := NewTraceAdapter(nil)
	span := createTestSpan(t, "op", trace.SpanKindServer)

	converted := adapter.convert(span)

	sc := span.SpanContext()
	assert.Equal(t, "00-"+sc.TraceID().String()+"-"+sc.SpanID().String()+"-01",
		converted.Tags["traceparent"])
}

func TestTraceAdapter_Convert_ParentSpanID(t *testing.T) {
	adapter := NewTraceAdapter(nil)
	child := createSpanWithParent(t, "child-op")

	converted := adapter.convert(child)

	assert.NotEmpty(t, converted.Tags["x-b3-parentspanid"])
	assert.Equal(t, converted.Tags["x-b3-parentspanid"], converted.ParentSpanID())
}

func TestTraceAdapter_Convert_EventsAndStatus(t *testing.T) {
	adapter := NewTraceAdapter(nil)
	span := createSpanWithEventsAndStatus(t)

	converted := adapter.convert(span)

	assert.Equal(t, "true", converted.Tags["error"])
	assert.Equal(t, codes.Error.String(), converted.Tags["otel.status_code"])
	assert.Equal(t, "operation failed", converted.Tags["otel.status_description"])

	annotations := make(map[string]bool)
	for _, anno := range converted.Annotations {
		annotations[anno.Value] = true
	}
	assert.True(t, annotations["http.method=GET"])
	assert.True(t, annotations["http.status_code=200"])
	assert.True(t, annotations["http.url=http://localhost:8080/"])
	assert.True(t, annotations["db.statement=SELECT 1"])
	assert.True(t, annotations["db.system=postgres"])
	assert.True(t, annotations["db.operation=select"])
	assert.True(t, annotations["exception exception.type=TimeoutError exception.count=1"])
}

func TestTraceAdapter_Convert_EmptyErrorAttribute(t *testing.T) {
	adapter := NewTraceAdapter(nil)
	span := createSpanWithAttributes(t, "test-op", trace.SpanKindInternal,
		attribute.String("error", ""))

	converted := adapter.convert(span)

	assert.Equal(t, "", converted.Tags["error"])
	assert.NotEqual(t, "true", converted.Tags["error"])
}

func TestExtractRemoteEndpoint(t *testing.T) {
	tests := []struct {
		name     string
		span     traceSDK.ReadOnlySpan
		expected *Endpoint
		checkNil bool
	}{
		{
			name: "HTTP endpoint",
			span: createSpanWithHTTPAttributes(t),
			expected: &Endpoint{
				ServiceName: "api.example.com",
				Port:        443,
				IPv4:        "api.example.com",
			},
			checkNil: false,
		},
		{
			name: "Database endpoint",
			span: createSpanWithDBAttributes(t),
			expected: &Endpoint{
				ServiceName: "users_db",
				Port:        5432,
				IPv4:        "localhost",
			},
			checkNil: false,
		},
		{
			name: "gRPC endpoint",
			span: createSpanWithGRPCAttributes(t),
			expected: &Endpoint{
				ServiceName: "UserService",
				Port:        50051,
				IPv4:        "grpc-server.local",
			},
			checkNil: false,
		},
		{
			name: "Kafka endpoint",
			span: createSpanWithKafkaAttributes(t),
			expected: &Endpoint{
				ServiceName: "orders-topic",
				IPv4:        "",
			},
			checkNil: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := NewTraceAdapter(nil)

			span := adapter.convert(tt.span)

			if tt.checkNil {
				assert.Nil(t, span.RemoteEndpoint)
				return
			}

			if tt.expected != nil {
				if tt.name == "Kafka endpoint" && span.RemoteEndpoint == nil {
					return
				}

				assert.NotNil(t, span.RemoteEndpoint)
				if span.RemoteEndpoint != nil {
					assert.Equal(t, tt.expected.ServiceName, span.RemoteEndpoint.ServiceName)
					assert.Equal(t, tt.expected.Port, span.RemoteEndpoint.Port)
					if tt.expected.IPv4 != "" {
						assert.Equal(t, tt.expected.IPv4, span.RemoteEndpoint.IPv4)
					}
				}
			}
		})
	}
}

func TestConvertKind(t *testing.T) {
	tests := []struct {
		kind     trace.SpanKind
		expected string
	}{
		{trace.SpanKindServer, "SERVER"},
		{trace.SpanKindClient, "CLIENT"},
		{trace.SpanKindProducer, "PRODUCER"},
		{trace.SpanKindConsumer, "CONSUMER"},
		{trace.SpanKindInternal, "INTERNAL"},
		{trace.SpanKind(999), "INTERNAL"},
	}

	for _, tt := range tests {
		t.Run(tt.expected, func(t *testing.T) {
			adapter := NewTraceAdapter(nil)
			span := createSpanWithKind(t, tt.kind)
			convertedSpan := adapter.convert(span)
			assert.Equal(t, tt.expected, convertedSpan.Kind)
		})
	}

	assert.Equal(t, "INTERNAL", NewTraceAdapter(nil).convertKind(trace.SpanKind(999)))
}

func TestAttributeValueToString(t *testing.T) {
	adapter := NewTraceAdapter(nil)

	assert.Equal(t, "true", adapter.attributeValueToString(attribute.Bool("b", true).Value))
	assert.Equal(t, "42", adapter.attributeValueToString(attribute.Int64("i", 42).Value))
	assert.Equal(t, "1.5", adapter.attributeValueToString(attribute.Float64("f", 1.5).Value))
	assert.Equal(t, "hello", adapter.attributeValueToString(attribute.String("s", "hello").Value))
	assert.Equal(t, `["a","b"]`, adapter.attributeValueToString(attribute.StringSlice("ss", []string{"a", "b"}).Value))
}

func BenchmarkTraceAdapter_Convert(b *testing.B) {
	adapter := NewTraceAdapter(nil)
	span := createTestSpan(b, "bench-span", trace.SpanKindInternal)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = adapter.convert(span)
	}
}

func BenchmarkTraceAdapter_AttributeToString(b *testing.B) {
	adapter := NewTraceAdapter(nil)
	attributes := []attribute.KeyValue{
		attribute.Bool("enabled", true),
		attribute.Int64("count", 42),
		attribute.Float64("latency", 1.5),
		attribute.String("method", "GET"),
		attribute.StringSlice("tags", []string{"a", "b"}),
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, attr := range attributes {
			benchmarkSink = adapter.attributeValueToString(attr.Value)
		}
	}
}

func BenchmarkSpanToRecord(b *testing.B) {
	span := &Span{
		ID:        "1234567890abcdef",
		TraceID:   "123e4567-e89b-12d3-a456-426614174000",
		Name:      "bench-operation",
		Kind:      "INTERNAL",
		Timestamp: time.Now().UnixMilli(),
		Duration:  42,
		LocalEndpoint: &Endpoint{
			ServiceName: "bench-service",
			IPv4:        "127.0.0.1",
		},
		Tags: map[string]string{
			"service.name":      "bench-service",
			"x-b3-sampled":      "1",
			"x-b3-spanid":       "1234567890abcdef",
			"x-b3-traceid":      "123e4567e89b12d3a456426614174000",
			"x-b3-parentspanid": "parent1234567890",
		},
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		benchmarkSink = spanToRecord(span)
	}
}

func createTestSpan(t testing.TB, name string, kind trace.SpanKind) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, name, kind)
}

func createSpanWithHTTPAttributes(t testing.TB) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, "http-request", trace.SpanKindClient,
		attribute.String("server.address", "api.example.com"),
		attribute.Int("server.port", 443),
		attribute.String("client.address", "192.168.1.100"),
	)
}

func createSpanWithDBAttributes(t testing.TB) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, "db-query", trace.SpanKindClient,
		attribute.String("db.name", "users_db"),
		attribute.String("db.connection_string", "postgres://user:pass@localhost:5432/db"),
		attribute.Int("net.peer.port", 5432),
	)
}

func createSpanWithGRPCAttributes(t testing.TB) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, "grpc-call", trace.SpanKindClient,
		attribute.String("rpc.service", "UserService"),
		attribute.String("server.address", "grpc-server.local"),
		attribute.Int("server.port", 50051),
	)
}

func createSpanWithKafkaAttributes(t testing.TB) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, "kafka-produce", trace.SpanKindProducer,
		attribute.String("messaging.destination.name", "orders-topic"),
	)
}

func createSpanWithKind(t testing.TB, kind trace.SpanKind) traceSDK.ReadOnlySpan {
	return createSpanWithAttributes(t, "test", kind)
}

func createSpanWithAttributes(t testing.TB, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) traceSDK.ReadOnlySpan {
	spanRecorder := tracetest.NewSpanRecorder()
	provider := traceSDK.NewTracerProvider(
		traceSDK.WithSpanProcessor(spanRecorder),
	)

	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Logf("Error shutting down provider: %v", err)
		}
	})

	tr := provider.Tracer("test-tracer")

	_, span := tr.Start(context.Background(), name, trace.WithSpanKind(kind))
	span.SetAttributes(attrs...)
	span.End()

	if err := provider.ForceFlush(context.Background()); err != nil {
		t.Logf("Error flushing provider: %v", err)
	}

	spans := spanRecorder.Ended()
	require.Len(t, spans, 1, "Expected 1 span, got %d", len(spans))

	return spans[0]
}

func createSpanWithParent(t testing.TB, name string) traceSDK.ReadOnlySpan {
	spanRecorder := tracetest.NewSpanRecorder()
	provider := traceSDK.NewTracerProvider(
		traceSDK.WithSpanProcessor(spanRecorder),
	)

	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Logf("Error shutting down provider: %v", err)
		}
	})

	tr := provider.Tracer("test-tracer")

	ctx, root := tr.Start(context.Background(), "root", trace.WithSpanKind(trace.SpanKindServer))
	root.End()
	_, child := tr.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
	child.End()

	if err := provider.ForceFlush(context.Background()); err != nil {
		t.Logf("Error flushing provider: %v", err)
	}

	spans := spanRecorder.Ended()
	require.Len(t, spans, 2, "Expected 2 spans, got %d", len(spans))

	for _, s := range spans {
		if s.Name() == name {
			return s
		}
	}

	t.Fatalf("child span %q not found", name)
	return nil
}

func createSpanWithEventsAndStatus(t testing.TB) traceSDK.ReadOnlySpan {
	spanRecorder := tracetest.NewSpanRecorder()
	provider := traceSDK.NewTracerProvider(
		traceSDK.WithSpanProcessor(spanRecorder),
	)

	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Logf("Error shutting down provider: %v", err)
		}
	})

	tr := provider.Tracer("test-tracer")

	_, span := tr.Start(context.Background(), "http-request",
		trace.WithSpanKind(trace.SpanKindClient))

	span.SetAttributes(
		attribute.String("http.method", "GET"),
		attribute.Int("http.status_code", 200),
		attribute.String("http.url", "http://localhost:8080/"),
		attribute.String("db.statement", "SELECT 1"),
		attribute.String("db.system", "postgres"),
		attribute.String("db.operation", "select"),
		attribute.String("error", "boom"),
	)
	span.AddEvent("exception", trace.WithAttributes(
		attribute.String("exception.type", "TimeoutError"),
		attribute.Int("exception.count", 1),
	))
	span.SetStatus(codes.Error, "operation failed")
	span.End()

	if err := provider.ForceFlush(context.Background()); err != nil {
		t.Logf("Error flushing provider: %v", err)
	}

	spans := spanRecorder.Ended()
	require.Len(t, spans, 1, "Expected 1 span, got %d", len(spans))

	return spans[0]
}
