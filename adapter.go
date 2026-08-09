package tracer

import (
	"context"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	traceSDK "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type TraceAdapter struct {
	tracer   *Tracer
	producer spanProducer
}

func NewTraceAdapter(t *Tracer) *TraceAdapter {
	if t == nil {
		return &TraceAdapter{}
	}
	return &TraceAdapter{tracer: t, producer: t.producer}
}

func (a *TraceAdapter) ExportSpans(ctx context.Context, spans []traceSDK.ReadOnlySpan) error {
	if a.producer == nil {
		return ErrNilProducer
	}

	for _, otelSpan := range spans {
		span := a.convert(otelSpan)
		msg := spanToRecord(span)

		results := a.producer.ProduceSync(ctx, msg)
		for _, result := range results {
			if result.Err != nil {
				return result.Err
			}
		}
	}

	return nil
}

func (a *TraceAdapter) Shutdown(ctx context.Context) error {
	_ = ctx
	return nil
}

func (a *TraceAdapter) convert(otelSpan traceSDK.ReadOnlySpan) *Span {
	span := &Span{
		ID:            otelSpan.SpanContext().SpanID().String(),
		TraceID:       otelSpan.SpanContext().TraceID().String(),
		Name:          otelSpan.Name(),
		Timestamp:     otelSpan.StartTime().UnixMilli(),
		Duration:      otelSpan.EndTime().UnixMilli() - otelSpan.StartTime().UnixMilli(),
		Kind:          a.convertKind(otelSpan.SpanKind()),
		Tags:          make(map[string]string),
		LocalEndpoint: a.localEndpoint(),
	}

	sc := otelSpan.SpanContext()
	if sc.IsValid() {
		span.AddTag("traceparent", a.formatW3CTraceparent(sc))
	}

	if parent := otelSpan.Parent(); parent.IsValid() {
		span.AddTag(tagParentSpanID, parent.SpanID().String())
	}

	if otelSpan.SpanKind() == trace.SpanKindClient {
		span.RemoteEndpoint = a.extractRemoteEndpoint(otelSpan)
	}

	for _, attr := range otelSpan.Attributes() {
		key := string(attr.Key)
		value := a.attributeValueToString(attr.Value)

		span.AddTag(key, value)

		switch key {
		case "http.method", "http.status_code", "http.url":
			span.AddAnnotate(key + "=" + value)
		case "db.statement", "db.system", "db.operation":
			span.AddAnnotate(key + "=" + value)
		case "error", "error.type":
			if value != "" {
				span.AddTag("error", "true")
			}
		}
	}

	for _, event := range otelSpan.Events() {
		var annotation strings.Builder
		annotation.WriteString(event.Name)
		for _, attr := range event.Attributes {
			annotation.WriteString(" " + string(attr.Key) + "=" + a.attributeValueToString(attr.Value))
		}
		span.AddAnnotate(annotation.String())
	}

	if status := otelSpan.Status(); status.Code != codes.Unset {
		span.AddTag("otel.status_code", status.Code.String())
		if status.Description != "" {
			span.AddTag("otel.status_description", status.Description)
		}
	}

	span.AddTag("duration_ms", strconv.FormatInt(span.Duration, 10))

	return span
}

func (a *TraceAdapter) localEndpoint() *Endpoint {
	if a.tracer == nil {
		return &Endpoint{}
	}
	return &Endpoint{
		ServiceName: a.tracer.ServiceName,
		IPv4:        a.tracer.ServiceIP,
	}
}

func (a *TraceAdapter) formatW3CTraceparent(sc trace.SpanContext) string {
	return "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
}

func (a *TraceAdapter) attributeValueToString(value attribute.Value) string {
	switch value.Type() {
	case attribute.BOOL:
		return strconv.FormatBool(value.AsBool())
	case attribute.INT64:
		return strconv.FormatInt(value.AsInt64(), 10)
	case attribute.FLOAT64:
		return strconv.FormatFloat(value.AsFloat64(), 'f', -1, 64)
	case attribute.STRING:
		return value.AsString()
	default:
		return value.String()
	}
}

func (a *TraceAdapter) convertKind(kind trace.SpanKind) string {
	switch kind {
	case trace.SpanKindServer:
		return "SERVER"
	case trace.SpanKindClient:
		return "CLIENT"
	case trace.SpanKindProducer:
		return "PRODUCER"
	case trace.SpanKindConsumer:
		return "CONSUMER"
	case trace.SpanKindInternal:
		return "INTERNAL"
	default:
		return "INTERNAL"
	}
}
