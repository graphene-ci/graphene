package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func seriesBackend(t *testing.T, status int, body string, seen *http.Request) *PromQL {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if seen != nil {
			*seen = *r
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return &PromQL{Base: server.URL, Client: server.Client()}
}

// Series come grouped by the labels asked for, whichever way the store
// spells them, sorted, each group with its count.
func TestMetricSeriesGroups(t *testing.T) {
	t.Parallel()
	body := `{"status":"success","isPartial":false,"data":[
		{"__name__":"up","graphene.agent":"x-2","job":"a"},{"__name__":"up","graphene.agent":"x-2","job":"b"},
		{"__name__":"up","graphene_agent":"x-1"},{"__name__":"cpu"}],"stats":{"n":[1]}}`
	var seen http.Request
	p := seriesBackend(t, http.StatusOK, body, &seen)
	sel := SelectorFor("t-a", "agent/x")
	sel.Since = time.Unix(150, 0)
	got, err := p.MetricSeries(context.Background(), sel, SeriesQuery{Start: time.Unix(100, 0), End: time.Unix(200, 0),
		By: []string{"__name__", "graphene.agent"}, Labels: map[string]string{`x"} or {"a`: `"}`, "graphene.entity": "docker/pg"}})
	if err != nil {
		t.Fatal(err)
	}
	want := SeriesList{By: []string{"__name__", "graphene.agent"}, Groups: []SeriesGroup{
		{Values: []string{"cpu", ""}, Series: 1}, {Values: []string{"up", "x-1"}, Series: 1}, {Values: []string{"up", "x-2"}, Series: 2}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
	if seen.Form.Get("start") != "150" || seen.Form.Get("end") != "200" {
		t.Fatalf("window %s..%s, want the record's birth 150..200", seen.Form.Get("start"), seen.Form.Get("end"))
	}
	matches := seen.Form["match[]"]
	if len(matches) != 4 {
		t.Fatalf("matchers %q", matches)
	}
	if want := `{"graphene.namespace"="t-a","graphene.agent"="x","graphene.entity"="docker/pg","x\"} or {\"a"="\"}"}`; matches[0] != want {
		t.Fatalf("matcher %s\nwant    %s", matches[0], want)
	}
	for _, m := range matches {
		if !strings.Contains(m, `amespace"="t-a"`) && !strings.Contains(m, `amespace="t-a"`) {
			t.Fatalf("a matcher without the namespace: %s", m)
		}
	}
}

func TestMetricSeriesBounds(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	for i := range 5 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"__name__":"m%d"}`, i)
	}
	five := `{"status":"success","data":[` + b.String() + `]}`
	for _, c := range []struct {
		name, body string
		limit      int
		groups     int
		truncated  bool
		fails      bool
	}{
		{name: "all fit", body: five, limit: 5, groups: 5},
		{name: "more than the limit", body: five, limit: 3, groups: 3, truncated: true},
		{name: "none", body: `{"status":"success","data":[]}`},
		{name: "null", body: `{"status":"success","data":null}`},
		{name: "cut short", body: five[:len(five)-4], fails: true},
		{name: "cut before the end", body: five[:len(five)-1], fails: true},
		{name: "not json", body: "<html>", fails: true},
		{name: "a limit above the maximum", body: five, limit: MaxSeriesLimit + 1, fails: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got, err := seriesBackend(t, http.StatusOK, c.body, nil).MetricSeries(context.Background(), SelectorFor("n", "run/r"), SeriesQuery{Limit: c.limit}.WithWindow(time.Unix(9000, 0)))
			if (err != nil) != c.fails {
				t.Fatalf("err = %v, want fails=%v", err, c.fails)
			}
			if len(got.Groups) != c.groups || got.Truncated != c.truncated {
				t.Fatalf("%d groups, truncated=%v", len(got.Groups), got.Truncated)
			}
		})
	}
	// More groups than any answer holds are cut while they are read.
	b.Reset()
	for i := range MaxSeriesLimit + 10 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"__name__":"m%d"}`, i)
	}
	huge, err := seriesBackend(t, http.StatusOK, `{"data":[`+b.String()+`]}`, nil).MetricSeries(context.Background(), SelectorFor("n", "run/r"),
		SeriesQuery{Limit: MaxSeriesLimit}.WithWindow(time.Unix(9000, 0)))
	if err != nil || len(huge.Groups) != MaxSeriesLimit || !huge.Truncated {
		t.Fatalf("%d groups, truncated=%v, %v", len(huge.Groups), huge.Truncated, err)
	}
	if err := (SeriesQuery{By: make([]string, MaxSeriesLabels+1)}).Validate(); err == nil {
		t.Fatal("any number of labels to group by was accepted")
	}
	n := 0
	if read, err := eachSeries(strings.NewReader(five), 2, func(map[string]string) { n++ }); err != nil || read != 3 || n != 2 {
		t.Fatalf("read %d, visited %d, %v; want one over the limit seen, none visited", read, n, err)
	}
	// Too many series for the backend is the caller's to narrow.
	_, err = seriesBackend(t, http.StatusUnprocessableEntity, `{"error":"the number of matching timeseries exceeds 30000"}`, nil).
		MetricSeries(context.Background(), SelectorFor("n", "run/r"), SeriesQuery{}.WithWindow(time.Unix(9000, 0)))
	var be *BackendError
	if !errors.As(err, &be) || !be.ClientFault() || !strings.Contains(err.Error(), "exceeds 30000") {
		t.Fatalf("got %v, want the backend's own refusal", err)
	}
}
