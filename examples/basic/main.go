package main

import (
	"context"
	"log"

	"github.com/nikon11211/tracer"
	"go.opentelemetry.io/otel"
	traceSDK "go.opentelemetry.io/otel/sdk/trace"
)

func main() {
	cfg := &tracer.Config{
		ServiceName: "basic-example",
		ServiceIP:   "127.0.0.1",
		Namespace:   "local",
		PodName:     "basic-example-pod",
		Brokers:     []string{"localhost:9092"},
		Topic:       "traces",
	}

	t, err := tracer.NewTracer(cfg)
	if err != nil {
		log.Fatalf("failed to create tracer: %v", err)
	}
	defer func() {
		if err := t.Close(); err != nil {
			log.Printf("failed to close tracer: %v", err)
		}
	}()

	setupTracing(t)

	_, span := otel.Tracer("basic-example").Start(context.Background(), "hello-world")
	span.End()
}

func setupTracing(t *tracer.Tracer) {
	exporter := tracer.NewTraceAdapter(t)
	tp := traceSDK.NewTracerProvider(
		traceSDK.WithBatcher(exporter),
		traceSDK.WithSampler(traceSDK.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
}
