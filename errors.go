package tracer

import "errors"

var (
	ErrNilConfig = errors.New("tracer: config is nil")

	ErrCreateClient = errors.New("tracer: failed to create kafka producer")

	ErrNilProducer = errors.New("tracer: producer is nil")

	ErrClosed = errors.New("tracer: tracer is closed")

	ErrInvalidTraceID = errors.New("tracer: invalid trace id")
)
