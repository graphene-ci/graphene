package blob

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// A listing names a namespace's blobs under a prefix, and only its own;
// addresses that leave the namespace are refused.
func TestFSList(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := NewFS(t.TempDir())
	for ns, locations := range map[string][]string{"a": {"sources/s/1", "sources/s/2", "blobs/x"}, "b": {"sources/s/3"}} {
		for _, l := range locations {
			if _, err := store.Put(ctx, ns, l, strings.NewReader("x")); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, c := range []struct {
		namespace, prefix string
		want              []string
	}{{"a", "sources/", []string{"sources/s/1", "sources/s/2"}}, {"a", "", []string{"blobs/x", "sources/s/1", "sources/s/2"}}, {"b", "blobs/", nil}, {"never-used", "", nil}} {
		got, err := store.List(ctx, c.namespace, c.prefix)
		if err != nil {
			t.Fatalf("%s %q: %v", c.namespace, c.prefix, err)
		}
		slices.Sort(got)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s %q: %v, want %v", c.namespace, c.prefix, got, c.want)
		}
	}
	for _, namespace := range []string{"", ".", "..", "a/b", "../a", `a\b`} {
		if _, err := store.List(ctx, namespace, ""); err == nil {
			t.Errorf("namespace %q was listed", namespace)
		}
		if _, err := store.Put(ctx, namespace, "x", strings.NewReader("x")); err == nil {
			t.Errorf("namespace %q was written to", namespace)
		}
	}
	for _, location := range []string{"", ".", "../b/sources/s/3", "x/../../b"} {
		if _, err := store.Get(ctx, "a", location); err == nil {
			t.Errorf("location %q was opened", location)
		}
	}
}
