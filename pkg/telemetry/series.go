package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// MetricSeries lists the record's series from the backend's index
// (/api/v1/series), grouped as they are read, so the answer is as large as
// its groups and not as the record. The scope is the selector itself: the
// caller gives label names and values, never an expression, and each is
// quoted into a matcher that can only narrow.
func (p *PromQL) MetricSeries(ctx context.Context, sel Selector, q SeriesQuery) (SeriesList, error) {
	if err := q.Validate(); err != nil {
		return SeriesList{}, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = DefaultSeriesLimit
	}
	list := SeriesList{By: q.By}
	if len(list.By) == 0 {
		list.By = []string{MetricName}
	}
	if q.Start = sel.After(q.Start); q.Start.After(q.End) {
		q.Start = q.End
	}
	// POST: a selector with many labels does not have to fit a URL.
	form := url.Values{
		"match[]": p.scopeMatchers(sel, q.Labels),
		"start":   {strconv.FormatInt(q.Start.Unix(), 10)},
		"end":     {strconv.FormatInt(q.End.Unix(), 10)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(p.Base, "/")+"/api/v1/series", strings.NewReader(form.Encode()))
	if err != nil {
		return SeriesList{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := p.Client.Do(req)
	if err != nil {
		return SeriesList{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := refusal("metrics", resp); err != nil {
		return SeriesList{}, err
	}
	// Groups past the largest answer are not gathered: what they would
	// hold in memory is never sent.
	groups, over := map[string]*SeriesGroup{}, false
	read, err := eachSeries(resp.Body, maxSeriesRead, func(labels map[string]string) {
		values := make([]string, len(list.By))
		for i, name := range list.By {
			values[i] = labelValue(labels, name)
		}
		key := strings.Join(values, "\x00")
		g, ok := groups[key]
		if !ok {
			if len(groups) >= MaxSeriesLimit {
				over = true
				return
			}
			g = &SeriesGroup{Values: values}
			groups[key] = g
		}
		g.Series++
	})
	if err != nil {
		return SeriesList{}, err
	}
	list.Groups = make([]SeriesGroup, 0, len(groups))
	for _, g := range groups {
		list.Groups = append(list.Groups, *g)
	}
	slices.SortFunc(list.Groups, func(a, b SeriesGroup) int { return slices.Compare(a.Values, b.Values) })
	list.Truncated = over || read > maxSeriesRead || len(list.Groups) > limit
	if len(list.Groups) > limit {
		list.Groups = slices.Clip(list.Groups[:limit])
	}
	return list, nil
}

// labelValue reads a label in either spelling a store may hold.
func labelValue(labels map[string]string, name string) string {
	if v, ok := labels[name]; ok {
		return v
	}
	return labels[strings.ReplaceAll(name, ".", "_")]
}

// eachSeries walks the "data" array of a series answer one label set at a
// time and says how many it saw; past the limit it stops, one over.
func eachSeries(body io.Reader, limit int, visit func(map[string]string)) (int, error) {
	bad := func(err error) (int, error) { return 0, fmt.Errorf("metrics backend: series: %w", err) }
	dec := json.NewDecoder(body)
	if tok, err := dec.Token(); err != nil {
		return bad(err)
	} else if tok != json.Delim('{') {
		return bad(errors.New("not an object"))
	}
	read := 0
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return bad(err)
		}
		if key != "data" {
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return bad(err)
			}
			continue
		}
		open, err := dec.Token()
		if err != nil {
			return bad(err)
		}
		if open == nil {
			continue // "data": null — no series
		}
		if open != json.Delim('[') {
			return bad(errors.New("data is not a list"))
		}
		for dec.More() {
			if read++; read > limit {
				return read, nil
			}
			var labels map[string]string
			if err := dec.Decode(&labels); err != nil {
				return bad(err)
			}
			visit(labels)
		}
		if _, err := dec.Token(); err != nil {
			return bad(err)
		}
	}
	// The closing brace: an answer cut short is an error, not a short list.
	if _, err := dec.Token(); err != nil {
		return bad(err)
	}
	return read, nil
}
