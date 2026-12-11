package getcmd

import "testing"

// An empty run list says which namespace it read.
func TestNoRunsNamesTheNamespace(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ namespace, want string }{
		{"", "No runs found."},
		{"default", `No runs found in namespace "default".`},
		{"t-stroppy-io", `No runs found in namespace "t-stroppy-io".`},
	} {
		if got := noRuns(c.namespace); got != c.want {
			t.Errorf("noRuns(%q) = %q, want %q", c.namespace, got, c.want)
		}
	}
}
