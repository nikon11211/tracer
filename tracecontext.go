package tracer

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func ExtractTraceContext(ctx context.Context) (traceID, spanID string, isValid bool) {
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() {
		return "", "", false
	}

	return sc.TraceID().String(), sc.SpanID().String(), true
}

func AddRequestIDToSpan(ctx context.Context, requestID string) {
	if requestID == "" {
		return
	}

	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String("X-Request-Id", requestID),
	)
}
