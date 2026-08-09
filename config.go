package tracer

type Config struct {
	Enable bool

	ServiceName string

	ServiceIP string

	Namespace string

	PodName string

	Brokers []string

	Topic string
}
