package tracer

import (
	"encoding/json"
	"time"
)

type Annotation struct {
	Timestamp int64  `json:"timestamp"`
	Value     string `json:"value"`
}

const (
	tagParentSpanID = "x-b3-parentspanid"
	tagTraceID      = "x-b3-traceid"
	tagSpanID       = "x-b3-spanid"

	emptyParentSpanID = "x-b3-parentspanid-empty"
	emptyTraceID      = "x-b3-traceid-empty"
	emptySpanID       = "x-b3-spanid-empty"
)

type Span struct {
	ID             string            `json:"id"`
	TraceID        string            `json:"traceId"`
	Name           string            `json:"name"`
	Timestamp      int64             `json:"timestamp"`
	Duration       int64             `json:"duration"`
	Kind           string            `json:"kind"`
	LocalEndpoint  *Endpoint         `json:"localEndpoint,omitempty"`
	RemoteEndpoint *Endpoint         `json:"remoteEndpoint,omitempty"`
	Annotations    []Annotation      `json:"annotations,omitempty"`
	Tags           map[string]string `json:"tags"`
}

func (s *Span) AddTag(key, value string) {
	if s.Tags == nil {
		s.Tags = make(map[string]string)
	}
	s.Tags[key] = value
}

func (s *Span) AddAnnotate(value string) {
	s.Annotations = append(s.Annotations, Annotation{
		Timestamp: time.Now().UnixMilli(),
		Value:     value,
	})
}

func (s *Span) SetParentSpanID(parentID string) {
	if parentID != "" {
		s.AddTag(tagParentSpanID, parentID)
	}
}

func (s *Span) ParentSpanID() string {
	if s.Tags == nil {
		return ""
	}
	return s.Tags[tagParentSpanID]
}

func (s *Span) SetTraceID(traceID string) {
	s.TraceID = traceID
	s.AddTag(tagTraceID, traceID)
}

func (s *Span) SetSpanID(spanID string) {
	s.ID = spanID
	s.AddTag(tagSpanID, spanID)
}

func (s *Span) SerializeFlattened() ([]byte, error) {
	result := make(map[string]any)

	result["traceId"] = s.TraceID
	result["id"] = s.ID
	result["name"] = s.Name
	result["timestamp"] = s.Timestamp
	result["duration"] = s.Duration
	result["kind"] = s.Kind

	parentID := s.ParentSpanID()
	if parentID != "" && parentID != emptyParentSpanID {
		result["parentId"] = parentID
	} else {
		result["parentId"] = nil
	}

	if s.LocalEndpoint != nil {
		if s.LocalEndpoint.ServiceName != "" {
			result["localServiceName"] = s.LocalEndpoint.ServiceName
		}
		if s.LocalEndpoint.IPv4 != "" {
			result["local_ipv4"] = s.LocalEndpoint.IPv4
		}
		if s.LocalEndpoint.IPv6 != "" {
			result["local_ipv6"] = s.LocalEndpoint.IPv6
		}
		if s.LocalEndpoint.Port != 0 {
			result["local_port"] = s.LocalEndpoint.Port
		}
	}

	if s.RemoteEndpoint != nil {
		if s.RemoteEndpoint.ServiceName != "" {
			result["remoteServiceName"] = s.RemoteEndpoint.ServiceName
		}
		if s.RemoteEndpoint.IPv4 != "" {
			result["remote_ipv4"] = s.RemoteEndpoint.IPv4
		}
		if s.RemoteEndpoint.IPv6 != "" {
			result["remote_ipv6"] = s.RemoteEndpoint.IPv6
		}
		if s.RemoteEndpoint.Port != 0 {
			result["remote_port"] = s.RemoteEndpoint.Port
		}
	}

	if len(s.Annotations) > 0 {
		annos := make([]map[string]any, len(s.Annotations))
		for i, anno := range s.Annotations {
			annos[i] = map[string]any{
				"value":     anno.Value,
				"timestamp": anno.Timestamp,
			}
		}
		if data, err := json.Marshal(annos); err == nil {
			result["annotations"] = string(data)
		}
	}

	for k, v := range s.Tags {
		if v == "" || v == emptyParentSpanID || v == emptyTraceID || v == emptySpanID {
			continue
		}

		key := "tag_" + k
		result[key] = v
	}

	return json.Marshal(result)
}

func (s *Span) finish() {
	s.Duration = time.Now().UnixMilli() - s.Timestamp
}
