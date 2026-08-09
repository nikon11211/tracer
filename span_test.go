package tracer

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpan_AddTag(t *testing.T) {
	tests := []struct {
		name     string
		span     *Span
		key      string
		value    string
		expected map[string]string
	}{
		{
			name:  "add tag to nil map",
			span:  &Span{},
			key:   "test.key",
			value: "test.value",
			expected: map[string]string{
				"test.key": "test.value",
			},
		},
		{
			name: "add tag to existing map",
			span: &Span{
				Tags: map[string]string{
					"existing": "value",
				},
			},
			key:   "new.key",
			value: "new.value",
			expected: map[string]string{
				"existing": "value",
				"new.key":  "new.value",
			},
		},
		{
			name: "overwrite existing tag",
			span: &Span{
				Tags: map[string]string{
					"test.key": "old.value",
				},
			},
			key:   "test.key",
			value: "new.value",
			expected: map[string]string{
				"test.key": "new.value",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.span.AddTag(tt.key, tt.value)
			assert.Equal(t, tt.expected, tt.span.Tags)
		})
	}
}

func TestSpan_AddAnnotate(t *testing.T) {
	span := &Span{
		Annotations: make([]Annotation, 0),
	}

	beforeTimestamp := time.Now().UnixMilli()
	span.AddAnnotate("test event")
	afterTimestamp := time.Now().UnixMilli()

	assert.Len(t, span.Annotations, 1)
	assert.Equal(t, "test event", span.Annotations[0].Value)
	assert.GreaterOrEqual(t, span.Annotations[0].Timestamp, beforeTimestamp)
	assert.LessOrEqual(t, span.Annotations[0].Timestamp, afterTimestamp)
}

func TestSpan_SetParentSpanID(t *testing.T) {
	tests := []struct {
		name     string
		span     *Span
		parentID string
		expected string
	}{
		{
			name:     "set valid parent id",
			span:     &Span{},
			parentID: "1234567890abcdef",
			expected: "1234567890abcdef",
		},
		{
			name:     "set empty parent id should not add tag",
			span:     &Span{},
			parentID: "",
			expected: "",
		},
		{
			name: "override existing parent id",
			span: &Span{
				Tags: map[string]string{
					"x-b3-parentspanid": "oldid",
				},
			},
			parentID: "newid",
			expected: "newid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.span.SetParentSpanID(tt.parentID)
			if tt.expected != "" {
				assert.Equal(t, tt.expected, tt.span.Tags["x-b3-parentspanid"])
			} else {
				assert.NotContains(t, tt.span.Tags, "x-b3-parentspanid")
			}
		})
	}
}

func TestSpan_ParentSpanID(t *testing.T) {
	tests := []struct {
		name     string
		span     *Span
		expected string
	}{
		{
			name: "get existing parent id",
			span: &Span{
				Tags: map[string]string{
					"x-b3-parentspanid": "1234567890abcdef",
				},
			},
			expected: "1234567890abcdef",
		},
		{
			name:     "get parent id when tags nil",
			span:     &Span{},
			expected: "",
		},
		{
			name: "get parent id when not exists",
			span: &Span{
				Tags: map[string]string{
					"other.tag": "value",
				},
			},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tt.span.ParentSpanID()
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSpan_SetTraceID(t *testing.T) {
	span := &Span{}
	traceID := "123e4567-e89b-12d3-a456-426614174000"

	span.SetTraceID(traceID)

	assert.Equal(t, traceID, span.TraceID)
	assert.Equal(t, traceID, span.Tags["x-b3-traceid"])
}

func TestSpan_SetSpanID(t *testing.T) {
	span := &Span{}
	spanID := "1234567890abcdef"

	span.SetSpanID(spanID)

	assert.Equal(t, spanID, span.ID)
	assert.Equal(t, spanID, span.Tags["x-b3-spanid"])
}

func TestSpan_SerializeFlattened(t *testing.T) {
	span := &Span{
		ID:        "1234567890abcdef",
		TraceID:   "123e4567-e89b-12d3-a456-426614174000",
		Name:      "test-operation",
		Timestamp: 1234567890,
		Duration:  100,
		Kind:      "SERVER",
		LocalEndpoint: &Endpoint{
			ServiceName: "test-service",
			IPv4:        "127.0.0.1",
			Port:        8080,
		},
		Tags: map[string]string{
			"test.key": "test.value",
		},
		Annotations: []Annotation{
			{Timestamp: 1234567890, Value: "event1"},
		},
	}

	data, err := span.SerializeFlattened()
	require.NoError(t, err)

	var result map[string]any
	err = json.Unmarshal(data, &result)
	require.NoError(t, err)

	assert.Equal(t, span.ID, result["id"])
	assert.Equal(t, span.TraceID, result["traceId"])
	assert.Equal(t, span.Name, result["name"])
	assert.Equal(t, float64(span.Timestamp), result["timestamp"])
	assert.Equal(t, float64(span.Duration), result["duration"])
	assert.Equal(t, span.Kind, result["kind"])
	assert.Nil(t, result["parentId"])
	assert.Equal(t, "test-service", result["localServiceName"])
	assert.Equal(t, "127.0.0.1", result["local_ipv4"])
	assert.Equal(t, float64(8080), result["local_port"])
	assert.Equal(t, "test.value", result["tag_test.key"])
	assert.Equal(t, `[{"timestamp":1234567890,"value":"event1"}]`, result["annotations"])
	assert.NotContains(t, result, "remoteServiceName")
}

func TestSpan_SerializeFlattened_ParentAndEndpoints(t *testing.T) {
	span := &Span{
		ID:        "child123",
		TraceID:   "trace123",
		Name:      "child-operation",
		Timestamp: 100,
		Duration:  10,
		Kind:      "CLIENT",
		LocalEndpoint: &Endpoint{
			ServiceName: "local-service",
			IPv6:        "::1",
			Port:        9000,
		},
		RemoteEndpoint: &Endpoint{
			ServiceName: "remote-service",
			IPv4:        "10.0.0.1",
			IPv6:        "::2",
			Port:        9090,
		},
		Tags: map[string]string{
			"good":              "v1",
			"empty":             "",
			"traceid-empty":     "x-b3-traceid-empty",
			"spanid-empty":      "x-b3-spanid-empty",
			"parentid-empty":    "x-b3-parentspanid-empty",
			"x-b3-traceid":      "trace123",
			"x-b3-spanid":       "child123",
			"x-b3-parentspanid": "parent456",
		},
	}

	data, err := span.SerializeFlattened()
	require.NoError(t, err)

	var result map[string]any
	err = json.Unmarshal(data, &result)
	require.NoError(t, err)

	assert.Equal(t, "parent456", result["parentId"])
	assert.Equal(t, "local-service", result["localServiceName"])
	assert.Equal(t, "::1", result["local_ipv6"])
	assert.Equal(t, float64(9000), result["local_port"])
	assert.Equal(t, "remote-service", result["remoteServiceName"])
	assert.Equal(t, "10.0.0.1", result["remote_ipv4"])
	assert.Equal(t, "::2", result["remote_ipv6"])
	assert.Equal(t, float64(9090), result["remote_port"])
	assert.Equal(t, "v1", result["tag_good"])
	assert.Equal(t, "trace123", result["tag_x-b3-traceid"])
	assert.Equal(t, "child123", result["tag_x-b3-spanid"])
	assert.Equal(t, "parent456", result["tag_x-b3-parentspanid"])

	assert.NotContains(t, result, "tag_empty")
	assert.NotContains(t, result, "tag_traceid-empty")
	assert.NotContains(t, result, "tag_spanid-empty")
	assert.NotContains(t, result, "tag_parentid-empty")
	assert.NotContains(t, result, "annotations")
}

func TestSpan_finish(t *testing.T) {
	span := &Span{
		Timestamp: time.Now().UnixMilli(),
		Duration:  0,
	}

	time.Sleep(10 * time.Millisecond)
	span.finish()

	assert.Greater(t, span.Duration, int64(0))
	assert.LessOrEqual(t, span.Duration, int64(1000))
}

func BenchmarkSpan_AddTag(b *testing.B) {
	span := &Span{
		Tags: make(map[string]string),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		span.AddTag("key", "value")
	}
}

func BenchmarkSpan_Serialize(b *testing.B) {
	span := &Span{
		ID:        "1234567890abcdef",
		TraceID:   "123e4567-e89b-12d3-a456-426614174000",
		Name:      "test-operation",
		Timestamp: 1234567890,
		Duration:  100,
		Kind:      "SERVER",
		LocalEndpoint: &Endpoint{
			ServiceName: "test-service",
			IPv4:        "127.0.0.1",
			Port:        8080,
		},
		Tags: map[string]string{
			"key1": "value1",
			"key2": "value2",
			"key3": "value3",
		},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = span.SerializeFlattened()
	}
}
