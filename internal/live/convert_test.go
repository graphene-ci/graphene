package live

import (
	"testing"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// Live records are named as the history is: the text when given, the
// number's band when not, nothing for unspecified.
func TestLiveSeverityFollowsTheReader(t *testing.T) {
	cases := map[string]struct {
		text string
		num  logspb.SeverityNumber
		want string
	}{
		"text wins, one case": {"warning", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "WARNING"},
		"number only error":   {"", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR, "ERROR"},
		"number only 20":      {"", logspb.SeverityNumber_SEVERITY_NUMBER_ERROR4, "ERROR"},
		"number only fatal":   {"", logspb.SeverityNumber_SEVERITY_NUMBER_FATAL, "FATAL"},
		"number only debug":   {"", logspb.SeverityNumber_SEVERITY_NUMBER_DEBUG, "DEBUG"},
		"unspecified":         {"", logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED, ""},
	}
	for name, c := range cases {
		if got := severityOf(&logspb.LogRecord{SeverityText: c.text, SeverityNumber: c.num}); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}
