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
)

func TestTracer_NewTracer(t *testing.T) {
	t.Run("nil config", func(t *testing.T) {
		tr, err := NewTracer(nil)
		require.ErrorIs(t, err, ErrNilConfig)
		assert.Nil(t, tr)
	})

	t.Run("empty brokers use kgo defaults", func(t *testing.T) {
		tr, err := NewTracer(&Config{
			ServiceName: "test-service",
			ServiceIP:   "127.0.0.1",
		})
		require.NoError(t, err)
		require.NotNil(t, tr)
		assert.NoError(t, tr.Close())
	})

	t.Run("invalid broker address", func(t *testing.T) {
		tr, err := NewTracer(&Config{Brokers: []string{"localhost:notaport"}})
		require.ErrorIs(t, err, ErrCreateClient)
		assert.Nil(t, tr)
	})

	t.Run("valid config", func(t *testing.T) {
		tr, err := NewTracer(&Config{
			ServiceName: "test-service",
			ServiceIP:   "127.0.0.1",
			Namespace:   "test-namespace",
			PodName:     "test-pod",
			Brokers:     []string{"127.0.0.1:1"},
			Topic:       "traces",
		})
		require.NoError(t, err)
		require.NotNil(t, tr)
		assert.Equal(t, "test-service", tr.ServiceName)

		assert.NoError(t, tr.Close())

		results := tr.ProduceSync(context.Background(), &kgo.Record{Value: []byte("x")})
		require.Len(t, results, 1)
		assert.ErrorIs(t, results[0].Err, ErrClosed)
	})
}

func TestTracer_StartSpan(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	cfg := &Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}
	tracerInstance := newTracerWithProducer(cfg, mockExporter)

	inputSpan := &Span{
		ID:      "1234567890abcdef",
		TraceID: "123e4567-e89b-12d3-a456-426614174000",
		Name:    "test-operation",
		Kind:    "SERVER",
	}

	result := tracerInstance.StartSpan(inputSpan)

	assert.Equal(t, inputSpan.ID, result.ID)
	assert.Equal(t, inputSpan.TraceID, result.TraceID)
	assert.Equal(t, inputSpan.Name, result.Name)
	assert.Equal(t, inputSpan.Kind, result.Kind)
	assert.Greater(t, result.Timestamp, int64(0))
	assert.NotNil(t, result.LocalEndpoint)
	assert.Equal(t, cfg.ServiceName, result.LocalEndpoint.ServiceName)
	assert.Equal(t, cfg.ServiceIP, result.LocalEndpoint.IPv4)

	assert.Equal(t, result.ID, result.Tags["x-b3-spanid"])
	assert.Equal(t, result.TraceID, result.Tags["x-b3-traceid"])
	assert.Equal(t, "1", result.Tags["x-b3-sampled"])
	assert.Equal(t, cfg.ServiceName, result.Tags["service.name"])
	assert.Equal(t, cfg.Namespace, result.Tags["namespace"])
	assert.Equal(t, cfg.PodName, result.Tags["pod.name"])
}

func TestTracer_StartSpan_WithParent(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	cfg := &Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}
	tracerInstance := newTracerWithProducer(cfg, mockExporter)

	inputSpan := &Span{
		ID:      "child1234567890",
		TraceID: "trace123",
		Name:    "child-operation",
		Kind:    "CLIENT",
		Annotations: []Annotation{
			{Timestamp: 1, Value: "custom event"},
		},
		RemoteEndpoint: &Endpoint{
			ServiceName: "remote-service",
			IPv4:        "10.0.0.1",
			Port:        8481,
		},
	}
	inputSpan.SetParentSpanID("parent1234567890")

	result := tracerInstance.StartSpan(inputSpan)

	assert.Equal(t, "parent1234567890", result.ParentSpanID())
	assert.Equal(t, inputSpan.Annotations, result.Annotations)
	assert.Equal(t, inputSpan.RemoteEndpoint, result.RemoteEndpoint)
}

func TestTracer_FinishSpan_Async(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	cfg := &Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}
	tracerInstance := newTracerWithProducer(cfg, mockExporter)

	span := &Span{
		ID:       "1234567890abcdef",
		TraceID:  "123e4567-e89b-12d3-a456-426614174000",
		Name:     "test-operation",
		Kind:     "SERVER",
		Duration: 0,
	}

	tracerInstance.FinishSpan(context.Background(), span)

	records := mockExporter.GetProducedRecords()
	assert.Len(t, records, 1)

	if len(records) > 0 {
		record := records[0]
		assert.Equal(t, "span_id", record.Headers[0].Key)
		assert.Equal(t, []byte(span.ID), record.Headers[0].Value)
		assert.Equal(t, "trace_id", record.Headers[1].Key)
		assert.Equal(t, []byte(span.TraceID), record.Headers[1].Value)
		assert.Equal(t, "kind", record.Headers[2].Key)
		assert.Equal(t, []byte(span.Kind), record.Headers[2].Value)

		var resultSpan Span
		err := json.Unmarshal(record.Value, &resultSpan)
		require.NoError(t, err)

		assert.Equal(t, span.ID, resultSpan.ID)
		assert.Equal(t, span.TraceID, resultSpan.TraceID)
		assert.Equal(t, span.Name, resultSpan.Name)
		assert.Greater(t, resultSpan.Duration, int64(0))
	}
}

func TestTracer_FinishSpanSync(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	cfg := &Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "test-namespace",
		PodName:     "test-pod",
	}
	tracerInstance := newTracerWithProducer(cfg, mockExporter)

	span := &Span{
		ID:        "1234567890abcdef",
		TraceID:   "123e4567-e89b-12d3-a456-426614174000",
		Name:      "test-operation",
		Kind:      "SERVER",
		Timestamp: time.Now().UnixMilli(),
		Duration:  0,
	}

	time.Sleep(10 * time.Millisecond)

	tracerInstance.FinishSpanSync(context.Background(), span)

	records := mockExporter.GetProducedRecords()
	assert.Len(t, records, 1)

	if len(records) > 0 {
		record := records[0]
		assert.Equal(t, "span_id", record.Headers[0].Key)
		assert.Equal(t, []byte(span.ID), record.Headers[0].Value)
		assert.Equal(t, "trace_id", record.Headers[1].Key)
		assert.Equal(t, []byte(span.TraceID), record.Headers[1].Value)
		assert.Equal(t, "kind", record.Headers[2].Key)
		assert.Equal(t, []byte(span.Kind), record.Headers[2].Value)

		var resultSpan Span
		err := json.Unmarshal(record.Value, &resultSpan)
		require.NoError(t, err)

		assert.Equal(t, span.ID, resultSpan.ID)
		assert.Equal(t, span.TraceID, resultSpan.TraceID)
		assert.Equal(t, span.Name, resultSpan.Name)

		assert.Greater(t, resultSpan.Duration, int64(0), "Duration should be greater than 0")
		assert.GreaterOrEqual(t, resultSpan.Duration, int64(10))
	}
}

func TestTracer_FinishSpanSync_ProduceError(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	mockExporter.syncFunc = func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		mockExporter.producedRecords = append(mockExporter.producedRecords, rs...)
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

	span := &Span{
		ID:      "1234567890abcdef",
		TraceID: "123e4567-e89b-12d3-a456-426614174000",
		Name:    "test-operation",
		Kind:    "SERVER",
	}

	tracerInstance.FinishSpanSync(context.Background(), span)

	records := mockExporter.GetProducedRecords()
	assert.Len(t, records, 1)
}

func TestTracer_Closed(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
	}, mockExporter)

	require.NoError(t, tracerInstance.Close())

	results := tracerInstance.ProduceSync(context.Background(), &kgo.Record{Value: []byte("x")})
	require.Len(t, results, 1)
	assert.ErrorIs(t, results[0].Err, ErrClosed)

	var promised error
	tracerInstance.Produce(context.Background(), &kgo.Record{Value: []byte("y")},
		func(record *kgo.Record, err error) {
			promised = err
		})
	assert.ErrorIs(t, promised, ErrClosed)

	tracerInstance.Produce(context.Background(), &kgo.Record{Value: []byte("z")}, nil)

	span := &Span{
		ID:      "1234567890abcdef",
		TraceID: "123e4567-e89b-12d3-a456-426614174000",
		Name:    "test-operation",
		Kind:    "SERVER",
	}
	tracerInstance.FinishSpan(context.Background(), span)
	tracerInstance.FinishSpanSync(context.Background(), span)

	assert.Empty(t, mockExporter.GetProducedRecords())
}

func TestTracer_Shutdown(t *testing.T) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "test-service",
		ServiceIP:   "127.0.0.1",
	}, mockExporter)

	require.NoError(t, tracerInstance.Shutdown(context.Background()))

	results := tracerInstance.ProduceSync(context.Background(), &kgo.Record{Value: []byte("x")})
	require.Len(t, results, 1)
	assert.ErrorIs(t, results[0].Err, ErrClosed)
}

func TestTracer_GenerateSpanID(t *testing.T) {
	tracerInstance := newTracerWithProducer(&Config{}, NewMockSpanExporter())

	spanID1 := tracerInstance.GenerateSpanID()
	spanID2 := tracerInstance.GenerateSpanID()

	assert.Len(t, spanID1, 16)
	assert.Len(t, spanID2, 16)
	assert.NotEqual(t, spanID1, spanID2)
}

func TestTracer_GenerateTraceID(t *testing.T) {
	tracerInstance := newTracerWithProducer(&Config{}, NewMockSpanExporter())

	traceID1 := tracerInstance.GenerateTraceID()
	traceID2 := tracerInstance.GenerateTraceID()

	assert.Len(t, traceID1, 36)
	assert.Len(t, traceID2, 36)
	assert.NotEqual(t, traceID1, traceID2)

	assert.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`, traceID1)
}

func TestTracer_ToHex(t *testing.T) {
	tracerInstance := newTracerWithProducer(&Config{}, NewMockSpanExporter())

	t.Run("valid uuid", func(t *testing.T) {
		hexStr, err := tracerInstance.ToHex("123e4567-e89b-12d3-a456-426614174000")
		require.NoError(t, err)
		assert.Equal(t, "123e4567e89b12d3a456426614174000", hexStr)
	})

	t.Run("wrong length", func(t *testing.T) {
		_, err := tracerInstance.ToHex("short")
		require.ErrorIs(t, err, ErrInvalidTraceID)
	})

	t.Run("invalid hex", func(t *testing.T) {
		_, err := tracerInstance.ToHex("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz")
		require.ErrorIs(t, err, ErrInvalidTraceID)
	})
}

func BenchmarkTracer_StartSpan(b *testing.B) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "bench-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "bench",
		PodName:     "bench-pod",
	}, mockExporter)

	inputSpan := &Span{
		ID:      "1234567890abcdef",
		TraceID: "123e4567-e89b-12d3-a456-426614174000",
		Name:    "bench-operation",
		Kind:    "INTERNAL",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tracerInstance.StartSpan(inputSpan)
	}
}

func BenchmarkTracer_FinishSpanSync(b *testing.B) {
	mockExporter := NewMockSpanExporter()
	tracerInstance := newTracerWithProducer(&Config{
		ServiceName: "bench-service",
		ServiceIP:   "127.0.0.1",
		Namespace:   "bench",
		PodName:     "bench-pod",
	}, mockExporter)

	ctx := context.Background()
	span := &Span{
		ID:        "1234567890abcdef",
		TraceID:   "123e4567-e89b-12d3-a456-426614174000",
		Name:      "bench-operation",
		Kind:      "INTERNAL",
		Timestamp: time.Now().UnixMilli(),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tracerInstance.FinishSpanSync(ctx, span)
	}
}

func BenchmarkTracer_GenerateSpanID(b *testing.B) {
	tracerInstance := newTracerWithProducer(&Config{}, NewMockSpanExporter())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tracerInstance.GenerateSpanID()
	}
}

func BenchmarkTracer_GenerateTraceID(b *testing.B) {
	tracerInstance := newTracerWithProducer(&Config{}, NewMockSpanExporter())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tracerInstance.GenerateTraceID()
	}
}
