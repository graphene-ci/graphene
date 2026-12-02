package temporalclient

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// sdkDial matches the SDK's client.Dial, not a package named ...client.
var sdkDial = regexp.MustCompile(`(^|[^A-Za-z0-9_])client\.Dial\(`)

// skipDirs are walked past: tools and dependencies, not the server.
var skipDirs = map[string]bool{"node_modules": true, ".git": true, "bin": true}

// Temporal is dialed in one place. A client made anywhere else starts
// workflows without a trace: the per-namespace workers once did, and no
// run had a start span.
func TestTemporalIsDialedInOnePlace(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	repo, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = repo.Close() }()

	var elsewhere []string
	relative := func(path string) string {
		return filepath.ToSlash(strings.TrimPrefix(path, root+string(filepath.Separator)))
	}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case d.IsDir():
			if skipDirs[d.Name()] && path != root {
				return filepath.SkipDir
			}
		case strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") && !strings.HasSuffix(path, ".pb.go"):
			raw, err := repo.ReadFile(relative(path))
			if err != nil {
				return err
			}
			// The SDK's own call, not this package's: "temporalclient.Dial("
			// is the one allowed way and contains the same letters.
			if sdkDial.Match(raw) && relative(path) != "internal/temporalclient/temporalclient.go" {
				elsewhere = append(elsewhere, relative(path))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(elsewhere) != 0 {
		t.Fatalf("Temporal dialed outside internal/temporalclient: %v", elsewhere)
	}
}

type activityKey struct{}

// A detached context carries no span and nothing else of its parent, but
// keeps the parent's deadline and dies when it does.
func TestDetached(t *testing.T) {
	t.Parallel()
	activity, cancelActivity := context.WithTimeout(context.Background(), time.Hour)
	defer cancelActivity()
	inActivity := context.WithValue(trace.ContextWithRemoteSpanContext(activity, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4, 5}, TraceFlags: trace.FlagsSampled,
	})), activityKey{}, "kept")

	rooted, release := Detached(inActivity)
	defer release()

	if trace.SpanFromContext(rooted).SpanContext().IsValid() {
		t.Fatal("a detached context still carries the activity's span")
	}
	if rooted.Value(activityKey{}) != nil {
		t.Fatal("a detached context still carries the activity's values")
	}
	activityDeadline, _ := activity.Deadline()
	rootedDeadline, ok := rooted.Deadline()
	if !ok || !rootedDeadline.Equal(activityDeadline) {
		t.Fatalf("deadline %v, want the activity's %v", rootedDeadline, activityDeadline)
	}

	cancelActivity()
	select {
	case <-rooted.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the detached context outlived its activity")
	}
	release()
	if rooted.Err() != context.Canceled {
		t.Fatalf("err %v after release, want canceled", rooted.Err())
	}
}
