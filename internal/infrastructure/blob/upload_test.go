package blob

import (
	"context"
	"strings"
	"testing"
)

func TestUploadLocationsAreTheirOwn(t *testing.T) {
	t.Parallel()
	a, b := UploadLocation("abc"), UploadLocation("abc")
	if a == b || !Exclusive(a) || !Exclusive(b) {
		t.Fatalf("two uploads of one content lie at %q and %q", a, b)
	}
	for _, shared := range []string{"blobs/abc", "blobs/abc/x", "artifacts/abc", "artifacts/abc/", "artifacts//x", "sources/a/b", ""} {
		if Exclusive(shared) {
			t.Errorf("%q passed for one upload's own", shared)
		}
	}
	if got := MarkedLocation(ReleasedMark("blobs/abc")); got != "blobs/abc" {
		t.Fatalf("a mark is about %q", got)
	}
}

// An upload of content an older server stored lies beside it.
func TestAnUploadLiesBesideTheSharedCopy(t *testing.T) {
	t.Parallel()
	store := NewFS(t.TempDir())
	for _, location := range []string{"blobs/abc", UploadLocation("abc"), ReleasedMark("blobs/abc")} {
		if _, err := store.Put(context.Background(), "ns", location, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	if all, err := store.List(context.Background(), "ns", ReleasedPrefix); err != nil || len(all) != 1 {
		t.Fatalf("marks %v, %v", all, err)
	}
}
