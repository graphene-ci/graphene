package live

// Logs are the one signal we render into our own wire message even
// when live: a log line converts from OTLP without loss (time,
// severity, body, attributes — that is the whole record), and one
// format for history and live keeps every log consumer trivial.
// Metrics and traces do NOT get this treatment: their OTLP shapes
// (buckets, exemplars, links) would lose in translation, so they
// travel as raw OTLP chunks.

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/graphene-ci/graphene/pkg/telemetry"
)

// LogRecordsFrom renders a routed log envelope's records.
func LogRecordsFrom(env Envelope) []telemetry.LogRecord {
	req, ok := env.Payload.(*collogspb.ExportLogsServiceRequest)
	if !ok {
		return nil
	}
	var out []telemetry.LogRecord
	for _, rl := range req.GetResourceLogs() {
		resAttrs := rl.GetResource().GetAttributes()
		for _, sl := range rl.GetScopeLogs() {
			for _, rec := range sl.GetLogRecords() {
				ts := rec.GetTimeUnixNano()
				if ts == 0 {
					ts = rec.GetObservedTimeUnixNano()
				}
				attrs := map[string]string{}
				for _, kv := range resAttrs {
					attrs[kv.GetKey()] = renderValue(kv.GetValue())
				}
				for _, kv := range rec.GetAttributes() {
					attrs[kv.GetKey()] = renderValue(kv.GetValue())
				}
				// The trace correlation: an OTLP log carries the ids of the
				// span it happened under. Surfaced as attributes (the same
				// keys VictoriaLogs stores them under for the history path),
				// so a log line links to its span — one join across signals.
				if tid := rec.GetTraceId(); len(tid) > 0 {
					attrs["trace_id"] = hex.EncodeToString(tid)
				}
				if sid := rec.GetSpanId(); len(sid) > 0 {
					attrs["span_id"] = hex.EncodeToString(sid)
				}
				out = append(out, telemetry.LogRecord{
					Time:       time.Unix(0, int64(ts)), //nolint:gosec // otel nanos
					Severity:   severityOf(rec),
					Body:       renderValue(rec.GetBody()),
					Attributes: attrs,
				})
			}
		}
	}
	return out
}

// severityOf names a live record's severity as the history reader does:
// the text when the emitter gave one, else the band of the number.
func severityOf(rec *logspb.LogRecord) string {
	if s := rec.GetSeverityText(); s != "" {
		return strings.ToUpper(s)
	}
	return telemetry.SeverityName(int(rec.GetSeverityNumber()))
}

// renderValue renders an OTLP AnyValue the way a log reader wants it.
func renderValue(v *commonpb.AnyValue) string {
	switch val := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return val.StringValue
	case *commonpb.AnyValue_BoolValue:
		return fmt.Sprintf("%t", val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return fmt.Sprintf("%d", val.IntValue)
	case *commonpb.AnyValue_DoubleValue:
		return fmt.Sprintf("%g", val.DoubleValue)
	case nil:
		return ""
	default:
		return v.String()
	}
}
