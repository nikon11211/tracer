package tracer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func TestExtractIPFromConnectionString(t *testing.T) {
	tests := []struct {
		connStr  string
		expected string
	}{
		{
			connStr:  "postgres://user:pass@localhost:5432/db",
			expected: "localhost",
		},
		{
			connStr:  "mysql://user:pass@192.168.1.100:3306/db",
			expected: "192.168.1.100",
		},
		{
			connStr:  "host=postgres-server port=5432 user=test",
			expected: "postgres-server",
		},
		{
			connStr:  "host=192.168.1.100 port=5432",
			expected: "192.168.1.100",
		},
		{
			connStr:  "host=localhost",
			expected: "localhost",
		},
		{
			connStr:  "mongodb://localhost:27017",
			expected: "",
		},
		{
			connStr:  "",
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.connStr, func(t *testing.T) {
			result := extractIPFromConnectionString(tt.connStr)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestExtractHostFromURL(t *testing.T) {
	adapter := NewTraceAdapter(nil)

	assert.Equal(t, "api.example.com", adapter.extractHostFromURL("http://api.example.com:8080/path"))
	assert.Equal(t, "example.com", adapter.extractHostFromURL("https://example.com/x"))
	assert.Equal(t, "plain-host", adapter.extractHostFromURL("plain-host"))
	assert.Equal(t, "", adapter.extractHostFromURL(""))
}

func TestExtractRemoteEndpoint_AdditionalAttributes(t *testing.T) {
	adapter := NewTraceAdapter(nil)

	tests := []struct {
		name  string
		attrs []attribute.KeyValue
		want  *Endpoint
	}{
		{
			name:  "legacy http url",
			attrs: []attribute.KeyValue{attribute.String("http.url", "http://api.example.com:8080/users")},
			want:  &Endpoint{ServiceName: "api.example.com", IPv4: "api.example.com"},
		},
		{
			name:  "http scheme only",
			attrs: []attribute.KeyValue{attribute.String("http.scheme", "https")},
			want:  &Endpoint{ServiceName: "https", IPv4: "https"},
		},
		{
			name: "legacy net peer",
			attrs: []attribute.KeyValue{
				attribute.String("net.peer.name", "peer.local"),
				attribute.Int("net.peer.port", 1234),
			},
			want: &Endpoint{ServiceName: "peer.local", IPv4: "peer.local", Port: 1234},
		},
		{
			name:  "socket peer addr",
			attrs: []attribute.KeyValue{attribute.String("net.sock.peer.addr", "10.1.2.3")},
			want:  &Endpoint{IPv4: "10.1.2.3"},
		},
		{
			name: "db host",
			attrs: []attribute.KeyValue{
				attribute.String("db.name", "mydb"),
				attribute.String("db.host", "db.local"),
			},
			want: &Endpoint{ServiceName: "mydb", IPv4: "db.local"},
		},
		{
			name:  "client address only",
			attrs: []attribute.KeyValue{attribute.String("client.address", "10.0.0.9")},
			want:  &Endpoint{IPv4: "10.0.0.9"},
		},
		{
			name: "prefer server over client address",
			attrs: []attribute.KeyValue{
				attribute.String("server.address", "srv.local"),
				attribute.String("client.address", "10.0.0.5"),
			},
			want: &Endpoint{ServiceName: "srv.local", IPv4: "srv.local"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			span := createSpanWithAttributes(t, "test-op", trace.SpanKindClient, tt.attrs...)
			got := adapter.extractRemoteEndpoint(span)
			assert.Equal(t, tt.want, got)
		})
	}
}
