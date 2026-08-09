package tracer

import (
	"strings"

	traceSDK "go.opentelemetry.io/otel/sdk/trace"
)

type Endpoint struct {
	ServiceName string `json:"serviceName"`
	IPv4        string `json:"ipv4"`
	IPv6        string `json:"ipv6,omitempty"`
	Port        int    `json:"port,omitempty"`
}

func (a *TraceAdapter) extractRemoteEndpoint(otelSpan traceSDK.ReadOnlySpan) *Endpoint {
	endpoint := &Endpoint{}

	for _, attr := range otelSpan.Attributes() {
		key := string(attr.Key)
		value := attr.Value.AsString()

		switch key {

		case "http.url", "http.scheme":
			if endpoint.ServiceName == "" {
				endpoint.ServiceName = a.extractHostFromURL(value)
			}
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = a.extractHostFromURL(value)
			}
		case "net.peer.name":
			if endpoint.ServiceName == "" {
				endpoint.ServiceName = value
			}
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = value
			}
		case "net.peer.port":
			endpoint.Port = int(attr.Value.AsInt64())
		case "net.sock.peer.addr":
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = value
			}

		case "db.name":
			if endpoint.ServiceName == "" {
				endpoint.ServiceName = value
			}
		case "db.host":
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = value
			}
		case "db.connection_string":
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = extractIPFromConnectionString(value)
			}

		case "rpc.service":
			if endpoint.ServiceName == "" {
				endpoint.ServiceName = value
			}

		case "server.address":
			if endpoint.ServiceName == "" {
				endpoint.ServiceName = value
			}
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = value
			}
		case "server.port":
			endpoint.Port = int(attr.Value.AsInt64())
		case "client.address":
			if endpoint.IPv4 == "" {
				endpoint.IPv4 = value
			}
		}
	}

	return endpoint
}

func (a *TraceAdapter) extractHostFromURL(url string) string {
	if strings.Contains(url, "://") {
		parts := strings.SplitN(url, "://", 2)
		if len(parts) > 1 {
			hostPort := strings.SplitN(parts[1], "/", 2)[0]
			host := strings.SplitN(hostPort, ":", 2)[0]
			return host
		}
	}
	return url
}

func extractIPFromConnectionString(connStr string) string {
	if strings.Contains(connStr, "@") {
		parts := strings.Split(connStr, "@")
		if len(parts) > 1 {
			hostPort := strings.Split(parts[1], "/")[0]
			host := strings.Split(hostPort, ":")[0]
			return host
		}
	}

	if strings.Contains(connStr, "host=") {
		start := strings.Index(connStr, "host=") + 5
		end := strings.IndexAny(connStr[start:], " ")
		if end == -1 {
			end = len(connStr) - start
		}
		return connStr[start : start+end]
	}

	return ""
}
