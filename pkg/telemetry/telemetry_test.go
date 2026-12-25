package telemetry

import (
	"testing"
	"time"
)

// A page token names a position exactly and survives the trip.
func TestLogCursorToken(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 9, 25, 8, 0, 0, 123456789, time.UTC)
	tok := LogCursor{Time: at, Skip: 3}.Token()
	back, err := ParseLogCursor(tok)
	if err != nil || !back.Time.Equal(at) || back.Skip != 3 {
		t.Fatalf("%q came back as %+v, %v", tok, back, err)
	}
	if tok := (LogCursor{}).Token(); tok != "" {
		t.Fatalf("no cursor gave the token %q", tok)
	}
	if c, err := ParseLogCursor(""); err != nil || !c.IsZero() {
		t.Fatalf("no token gave %+v, %v", c, err)
	}
	for _, bad := range []string{"zzz", "MTIz", tok[1:]} {
		if _, err := ParseLogCursor(bad); err == nil {
			t.Errorf("token %q was accepted", bad)
		}
	}
}

// A page above the limit is refused, not silently cut.
func TestLogQueryValidate(t *testing.T) {
	t.Parallel()
	if err := (LogQuery{Limit: MaxLogLimit}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (LogQuery{Limit: MaxLogLimit + 1}).Validate(); err == nil {
		t.Fatal("a limit above the maximum was accepted")
	}
}

// The unset bounds of a metrics read: up to now, the default window back.
func TestMetricsWindowDefaults(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 9, 25, 8, 0, 0, 0, time.UTC)
	end := now.Add(-24 * time.Hour)
	start := end.Add(-time.Minute)
	for _, c := range []struct {
		name     string
		in, want MetricsQuery
	}{
		{"nothing said", MetricsQuery{}, MetricsQuery{Start: now.Add(-time.Hour), End: now}},
		{"an end", MetricsQuery{End: end}, MetricsQuery{Start: end.Add(-time.Hour), End: end}},
		{"both", MetricsQuery{Start: start, End: end}, MetricsQuery{Start: start, End: end}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if got := c.in.WithWindow(now); got != c.want {
				t.Fatalf("%+v, want %+v", got, c.want)
			}
		})
	}
}
