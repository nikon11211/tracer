package tracer

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type MockSpanExporter struct {
	producedRecords []*kgo.Record
	produceFunc     func(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	syncFunc        func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

func NewMockSpanExporter() *MockSpanExporter {
	m := &MockSpanExporter{
		producedRecords: make([]*kgo.Record, 0),
	}

	m.produceFunc = func(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
		m.producedRecords = append(m.producedRecords, r)
		if promise != nil {
			promise(r, nil)
		}
	}

	m.syncFunc = func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		m.producedRecords = append(m.producedRecords, rs...)
		results := make(kgo.ProduceResults, len(rs))
		for i, r := range rs {
			results[i] = kgo.ProduceResult{Record: r, Err: nil}
		}
		return results
	}

	return m
}

func (m *MockSpanExporter) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	return m.syncFunc(ctx, rs...)
}

func (m *MockSpanExporter) Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	m.produceFunc(ctx, r, promise)
}

func (m *MockSpanExporter) GetProducedRecords() []*kgo.Record {
	return m.producedRecords
}

func (m *MockSpanExporter) Clear() {
	m.producedRecords = make([]*kgo.Record, 0)
}
