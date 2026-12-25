// Package telemetry is the READ side of the telemetry plane:
// dimensions 3-5 of the observe surface, queried from the backends by
// the graphene correlation attributes. Metrics and traces speak
// STANDARD surfaces (PromQL, the Jaeger API) — those drivers work
// against any conforming backend; logs have no de-facto standard, so
// that one access is isolated behind the Logs interface (LogsQL driver
// today).
//
// The package is importable: whoever keeps a store of the same rows — an
// archive of finished runs — reads it with the very scoping, fencing and
// paging the door reads the live one with. A scoped read (Query, Facets,
// Series, Search) stays inside its Selector whatever the caller's own
// expression says. The Raw* reads carry no scope at all: they are for an
// administrator, never for a tenant's query. Who may read which ref is
// the importer's to decide, before it builds a Selector.
package telemetry

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Selector correlates signals to one entity: the namespace always, and
// the attribute the ref maps to (graphene.run for runs, graphene.agent
// for agents, graphene.entity for everything else).
type Selector struct {
	Namespace string
	// Attribute/Value is the ref's correlation pair.
	Attribute string
	Value     string
	// AltAttribute names the SECOND axis of the same question, ORed
	// with the first; empty means one axis is enough.
	AltAttribute string
	AltValue     string
	// Since is when THIS record was born. A ref is a name, and names are
	// reused: run after run declares agent/db-1, docker/pg. Each is a new
	// record, and the signals of the previous bearer of the name are not
	// its history. Zero means unknown — no bound.
	Since time.Time
}

// After is the later of the caller's own lower bound and the record's
// birth: nothing older than the record belongs to it.
func (s Selector) After(since time.Time) time.Time {
	if s.Since.After(since) {
		return s.Since
	}
	return since
}

// SelectorFor maps an entity ref to its correlation attribute.
func SelectorFor(namespace, ref string) Selector {
	s := Selector{Namespace: namespace, Attribute: "graphene.entity", Value: ref}
	// A run's and an agent's OWN signals carry the context attributes
	// (the emitter's identity); the operational signals ABOUT the same
	// record carry the subject attribute. One question, two axes — the
	// selector names both and the drivers OR them.
	if id, ok := strings.CutPrefix(ref, "run/"); ok {
		s.Attribute, s.Value = "graphene.run", id
		s.AltAttribute, s.AltValue = "graphene.entity", ref
	} else if id, ok := strings.CutPrefix(ref, "agent/"); ok {
		s.Attribute, s.Value = "graphene.agent", id
		s.AltAttribute, s.AltValue = "graphene.entity", ref
	}
	return s
}

// LogRecord is one log line of an entity.
type LogRecord struct {
	Time       time.Time
	Severity   string
	Body       string
	Attributes map[string]string
}

// Limits of a log selection.
const (
	DefaultLogLimit   = 1000
	MaxLogLimit       = 10000
	DefaultFacetLimit = 50
)

// LogQuery is one selection of a record's logs: the bounds, the page, the
// filters — and Filter, the caller's own LogsQL, ANDed INSIDE the record's
// scope so no expression escapes it.
type LogQuery struct {
	Since, Until time.Time
	// Limit caps one page; zero means DefaultLogLimit.
	Limit int
	// Desc orders newest first.
	Desc bool
	// Cursor continues a page: the time of the last record delivered and
	// how many records with that very time were delivered already.
	Cursor LogCursor
	// Filter is a LogsQL filter in the backend's language.
	Filter string
	// Severities keeps records of these severities (INFO, WARN, ...).
	Severities []string
	// Attributes keeps records whose attribute equals the value (stream,
	// graphene.agent, graphene.entity, a job's name).
	Attributes map[string]string
	// Text keeps records whose body contains the text, as a
	// case-insensitive substring — in the history and live alike.
	Text string
}

// Validate refuses a page larger than one answer may be.
func (q LogQuery) Validate() error {
	if q.Limit > MaxLogLimit {
		return &ClientError{Msg: fmt.Sprintf("limit %d is above %d", q.Limit, MaxLogLimit)}
	}
	return nil
}

// Admits tells whether a record that arrived LIVE belongs to this
// selection: the same severities, attributes, text and upper bound the
// backend applied to the history. Filter — the backend's language — has
// no evaluator here; a follow with a Filter is refused at the door.
func (q LogQuery) Admits(rec LogRecord) bool {
	if !q.Until.IsZero() && !rec.Time.Before(q.Until) {
		return false
	}
	if len(q.Severities) > 0 && !slices.ContainsFunc(q.Severities, func(s string) bool { return strings.EqualFold(s, rec.Severity) }) {
		return false
	}
	for k, v := range q.Attributes {
		if rec.Attributes[k] != v {
			return false
		}
	}
	if q.Text != "" && !strings.Contains(strings.ToLower(rec.Body), strings.ToLower(q.Text)) {
		return false
	}
	return true
}

// LogCursor is the position of a page: records are ordered by (time,
// stream, body), so the time of the last delivered record and the count
// of records carrying that time name the next one exactly — equal
// timestamps are not lost.
type LogCursor struct {
	Time time.Time
	Skip int
}

// IsZero reports an unset cursor.
func (c LogCursor) IsZero() bool { return c.Time.IsZero() }

// Token is the cursor as an opaque page token: base64 of
// "<unix nanos>:<skip>"; empty for an unset cursor.
func (c LogCursor) Token() string {
	if c.IsZero() {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(c.Time.UnixNano(), 10) + ":" + strconv.Itoa(c.Skip)))
}

// ParseLogCursor reads a page token back; an empty one is the unset cursor.
func ParseLogCursor(token string) (LogCursor, error) {
	if token == "" {
		return LogCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return LogCursor{}, &ClientError{Msg: "page token: " + err.Error()}
	}
	at, skip, ok := strings.Cut(string(raw), ":")
	nanos, err1 := strconv.ParseInt(at, 10, 64)
	n, err2 := strconv.Atoi(skip)
	if !ok || err1 != nil || err2 != nil || n < 0 {
		return LogCursor{}, &ClientError{Msg: "page token: not one this reader gave"}
	}
	return LogCursor{Time: time.Unix(0, nanos), Skip: n}, nil
}

// LogPage is one page of a selection.
type LogPage struct {
	Records []LogRecord
	// Truncated: the selection had more than Limit; Next continues it.
	Truncated bool
	Next      LogCursor
}

// Facet is the values one field takes within a selection, with counts.
type Facet struct {
	Field  string
	Values []FacetValue
}

// FacetValue is one value and how many records carry it.
type FacetValue struct {
	Value string
	Hits  int64
}

// Logs reads dimension 3.
type Logs interface {
	// Query returns one page of the selection.
	Query(ctx context.Context, sel Selector, q LogQuery) (LogPage, error)
	// Facets counts the values of fields within the selection.
	Facets(ctx context.Context, sel Selector, q LogQuery, fields []string, limit int) ([]Facet, error)
}

// Metric range limits.
const (
	// MaxMetricPoints bounds one range query per series — Prometheus's own
	// ceiling for query_range.
	MaxMetricPoints = 11000
	MinMetricStep   = time.Second
	// DefaultMetricsWindow is how far back a read without a start goes.
	DefaultMetricsWindow = time.Hour
	// defaultStepFloor is the coarsest default: range/200 but never finer.
	defaultStepFloor = 15 * time.Second
)

// MetricsQuery is one range read: the window, the resolution, and Expr —
// the caller's own PromQL evaluated inside the record's scope; empty Expr
// reads every series of the record.
type MetricsQuery struct {
	Start, End time.Time
	// Step is the resolution; zero lets the backend pick (range/200, at
	// least 15s).
	Step time.Duration
	Expr string
}

// WithWindow fills the bounds the caller left unset: the end is now, the
// start DefaultMetricsWindow before the end.
func (q MetricsQuery) WithWindow(now time.Time) MetricsQuery {
	if q.End.IsZero() {
		q.End = now
	}
	if q.Start.IsZero() {
		q.Start = q.End.Add(-DefaultMetricsWindow)
	}
	return q
}

// StepOrDefault is the step a query runs with.
func (q MetricsQuery) StepOrDefault() time.Duration {
	if q.Step > 0 {
		return q.Step
	}
	return max(q.End.Sub(q.Start)/200, defaultStepFloor).Truncate(time.Second)
}

// Validate refuses a resolution the backend would refuse.
func (q MetricsQuery) Validate() error {
	if q.Step == 0 {
		return nil
	}
	if q.Step < MinMetricStep {
		return &ClientError{Msg: fmt.Sprintf("step %s is below %s", q.Step, MinMetricStep)}
	}
	if points := q.End.Sub(q.Start) / q.Step; points > MaxMetricPoints {
		return &ClientError{Msg: fmt.Sprintf("step %s over %s makes %d points per series; the limit is %d — widen the step or narrow the range", q.Step, q.End.Sub(q.Start).Truncate(time.Second), points, MaxMetricPoints)}
	}
	return nil
}

// Metrics reads dimension 4; the result is the backend's standard JSON
// (a PromQL range response).
type Metrics interface {
	Series(ctx context.Context, sel Selector, q MetricsQuery) (json.RawMessage, error)
	// MetricSeries lists which series the record has, without samples.
	MetricSeries(ctx context.Context, sel Selector, q SeriesQuery) (SeriesList, error)
}

// Limits of a series listing.
const (
	DefaultSeriesLimit = 10000
	MaxSeriesLimit     = 50000
	// MaxSeriesLabels bounds the labels a listing groups or narrows by:
	// each is kept once per group.
	MaxSeriesLabels = 32
	// maxSeriesRead bounds how many series one listing reads off the
	// backend before it calls the answer truncated.
	maxSeriesRead = 500000
)

// MetricName is the label that holds a metric's name.
const MetricName = "__name__"

// SeriesQuery asks which series a record has within a window.
type SeriesQuery struct {
	Start, End time.Time
	// By are the labels to tell series apart by; empty means MetricName.
	By []string
	// Labels narrow the series to those whose label equals the value.
	Labels map[string]string
	// Limit caps the groups; zero means DefaultSeriesLimit.
	Limit int
}

// WithWindow fills the bounds the caller left unset, as MetricsQuery's.
func (q SeriesQuery) WithWindow(now time.Time) SeriesQuery {
	w := MetricsQuery{Start: q.Start, End: q.End}.WithWindow(now)
	q.Start, q.End = w.Start, w.End
	return q
}

// Validate refuses a listing larger than one answer may be.
func (q SeriesQuery) Validate() error {
	if q.Limit > MaxSeriesLimit {
		return &ClientError{Msg: fmt.Sprintf("limit %d is above %d", q.Limit, MaxSeriesLimit)}
	}
	if len(q.By) > MaxSeriesLabels || len(q.Labels) > MaxSeriesLabels {
		return &ClientError{Msg: fmt.Sprintf("at most %d labels to group by and as many to narrow by", MaxSeriesLabels)}
	}
	return nil
}

// SeriesList is the record's series grouped by the labels By names.
type SeriesList struct {
	By []string
	// Groups are sorted by their values.
	Groups []SeriesGroup
	// Truncated: there was more than the list holds.
	Truncated bool
}

// SeriesGroup is the series that share the values of By, in its order;
// a label they do not have is empty.
type SeriesGroup struct {
	Values []string
	Series int64
}

// Traces reads dimension 5; the result is standard Jaeger JSON. Params
// are the caller's own Jaeger search parameters, evaluated inside the
// record's scope; empty reads the record's traces.
type Traces interface {
	Search(ctx context.Context, sel Selector, params string, limit int) (json.RawMessage, error)
}

// ClientError is a request the backend or the door refuses as malformed —
// the caller's fault, InvalidArgument at the door.
type ClientError struct{ Msg string }

func (e *ClientError) Error() string { return e.Msg }

// BackendError is a non-2xx answer of a telemetry backend. A 4xx is the
// query's fault (InvalidArgument), anything else the backend's
// (Unavailable) — the door tells them apart by this.
type BackendError struct {
	Backend string
	Status  int
	Body    string
}

func (e *BackendError) Error() string {
	return fmt.Sprintf("%s backend: %d: %s", e.Backend, e.Status, strings.TrimSpace(e.Body))
}

// ClientFault reports whether the backend blamed the query.
func (e *BackendError) ClientFault() bool { return e.Status >= 400 && e.Status < 500 }

// ErrScopedQueryUnsupported is a backend that cannot lay a scope over an
// arbitrary expression of its language.
var ErrScopedQueryUnsupported = errors.New("this backend cannot scope an arbitrary query to one record")

// readBackend reads a backend reply and turns a non-2xx status into a
// BackendError.
func readBackend(backend string, resp *http.Response, limit int64) ([]byte, error) {
	defer func() { _ = resp.Body.Close() }()
	if err := refusal(backend, resp); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(resp.Body, limit))
}

// refusal is a non-2xx reply as a BackendError.
func refusal(backend string, resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return &BackendError{Backend: backend, Status: resp.StatusCode, Body: string(raw)}
}
