package tracer

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	traceSDK "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestExtractTraceContext(t *testing.T) {
	t.Run("no span in context", func(t *testing.T) {
		traceID, spanID, isValid := ExtractTraceContext(context.Background())
		assert.False(t, isValid)
		assert.Empty(t, traceID)
		assert.Empty(t, spanID)
	})

	t.Run("valid span context", func(t *testing.T) {
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    trace.TraceID{0x01},
			SpanID:     trace.SpanID{0x02},
			TraceFlags: trace.FlagsSampled,
		})
		ctx := trace.ContextWithRemoteSpanContext(context.Background(), sc)

		traceID, spanID, isValid := ExtractTraceContext(ctx)
		assert.True(t, isValid)
		assert.Equal(t, sc.TraceID().String(), traceID)
		assert.Equal(t, sc.SpanID().String(), spanID)
	})
}

func TestAddRequestIDToSpan(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	provider := traceSDK.NewTracerProvider(
		traceSDK.WithSpanProcessor(spanRecorder),
	)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
	})

	tr := provider.Tracer("test-tracer")

	ctx, noIDSpan := tr.Start(context.Background(), "op1")
	AddRequestIDToSpan(ctx, "")
	noIDSpan.End()

	ctx, idSpan := tr.Start(context.Background(), "op2")
	AddRequestIDToSpan(ctx, "rq-42")
	idSpan.End()

	_ = provider.ForceFlush(context.Background())
	ended := spanRecorder.Ended()
	assert.Len(t, ended, 2)

	assert.Empty(t, ended[0].Attributes())

	var found bool
	for _, attr := range ended[1].Attributes() {
		if string(attr.Key) == "X-Request-Id" && attr.Value.AsString() == "rq-42" {
			found = true
		}
	}
	assert.True(t, found)
}
