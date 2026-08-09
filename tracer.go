package tracer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type spanProducer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults

	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

type Tracer struct {
	*Config
	producer spanProducer
	client   *kgo.Client
	closed   atomic.Bool
}

func NewTracer(cfg *Config) (*Tracer, error) {
	if cfg == nil {
		return nil, ErrNilConfig
	}

	opts := make([]kgo.Opt, 0, 2)
	if len(cfg.Brokers) > 0 {
		opts = append(opts, kgo.SeedBrokers(cfg.Brokers...))
	}
	if cfg.Topic != "" {
		opts = append(opts, kgo.DefaultProduceTopic(cfg.Topic))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCreateClient, err)
	}

	return &Tracer{Config: cfg, client: client, producer: client}, nil
}

func newTracerWithProducer(cfg *Config, p spanProducer) *Tracer {
	return &Tracer{Config: cfg, producer: p}
}

func (t *Tracer) StartSpan(span *Span) *Span {
	s := &Span{
		ID:          span.ID,
		TraceID:     span.TraceID,
		Name:        span.Name,
		Kind:        span.Kind,
		Timestamp:   time.Now().UnixMilli(),
		Tags:        make(map[string]string),
		Annotations: make([]Annotation, 0),
		LocalEndpoint: &Endpoint{
			ServiceName: t.ServiceName,
			IPv4:        t.ServiceIP,
		},
	}

	if span.Tags != nil {
		maps.Copy(s.Tags, span.Tags)
	}

	if span.Annotations != nil {
		s.Annotations = append(s.Annotations, span.Annotations...)
	}

	if span.RemoteEndpoint != nil {
		s.RemoteEndpoint = span.RemoteEndpoint
	}

	s.SetSpanID(span.ID)
	s.SetTraceID(span.TraceID)

	s.AddTag("service.name", t.ServiceName)
	s.AddTag("namespace", t.Namespace)
	s.AddTag("pod.name", t.PodName)
	s.AddTag("x-b3-sampled", "1")

	return s
}

func (t *Tracer) FinishSpan(ctx context.Context, span *Span) {
	t.finishSpan(ctx, span, false)
}

func (t *Tracer) FinishSpanSync(ctx context.Context, span *Span) {
	t.finishSpan(ctx, span, true)
}

func (t *Tracer) GenerateSpanID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (t *Tracer) GenerateTraceID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (t *Tracer) ToHex(uuid string) (string, error) {
	clean := strings.ReplaceAll(uuid, "-", "")

	if len(clean) != 32 {
		return "", fmt.Errorf("%w: got %d hex chars, want 32 for %q",
			ErrInvalidTraceID, len(clean), uuid)
	}

	if _, err := hex.DecodeString(clean); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidTraceID, err)
	}

	return clean, nil
}

func (t *Tracer) Close() error {
	if t.client != nil {
		t.client.Close()
	}
	t.closed.Store(true)
	return nil
}

func (t *Tracer) Shutdown(ctx context.Context) error {
	_ = ctx
	return t.Close()
}

func (t *Tracer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	if t.closed.Load() {
		return resultsWithErr(rs, ErrClosed)
	}
	return t.producer.ProduceSync(ctx, rs...)
}

func (t *Tracer) Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	if t.closed.Load() {
		if promise != nil {
			promise(r, ErrClosed)
		}
		return
	}
	t.producer.Produce(ctx, r, promise)
}

func (t *Tracer) finishSpan(ctx context.Context, span *Span, sync bool) {
	span.finish()

	msg := spanToRecord(span)

	if sync {
		results := t.ProduceSync(ctx, msg)
		for _, result := range results {
			if result.Err != nil {
				return
			}
		}
		return
	}

	t.Produce(ctx, msg, nil)
}

func spanToRecord(span *Span) *kgo.Record {
	data, _ := span.SerializeFlattened()
	return &kgo.Record{
		Headers: []kgo.RecordHeader{
			{Key: "span_id", Value: []byte(span.ID)},
			{Key: "trace_id", Value: []byte(span.TraceID)},
			{Key: "kind", Value: []byte(span.Kind)},
		},
		Value: data,
	}
}

func resultsWithErr(rs []*kgo.Record, err error) kgo.ProduceResults {
	results := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		results[i] = kgo.ProduceResult{Record: r, Err: err}
	}
	return results
}
