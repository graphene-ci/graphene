package blob

import (
	"context"
	"strings"
	"testing"
)

var sum = strings.Repeat("ab", 32)

func TestUploadLocationsAreTheirOwn(t *testing.T) {
	t.Parallel()
	a, b := UploadLocation(sum), UploadLocation(sum)
	if a == b || !Exclusive(a) || !Exclusive(b) {
		t.Fatalf("two uploads of one content lie at %q and %q", a, b)
	}
	id := strings.TrimPrefix(a, "artifacts/"+sum+"/")
	for _, other := range []string{
		"", "blobs/" + sum, "artifacts/" + sum, "artifacts/" + sum + "/", "artifacts/abc/" + id, "artifacts/" + sum + "/1",
		"sources/" + sum + "/" + id, a + "/x", a + "/../../../sources/s", "artifacts/" + sum + "/../../sources/s", "/" + a, strings.ToUpper(a),
	} {
		if Exclusive(other) {
			t.Errorf("%q passed for one upload's own", other)
		}
	}
	if !Shared("blobs/" + sum) {
		t.Error("the old form is not recognised")
	}
	for _, other := range []string{"", a, "blobs/abc", "blobs/" + sum + "/x", "sources/" + sum, "blobs/../sources/s"} {
		if Shared(other) {
			t.Errorf("%q passed for a shared location", other)
		}
	}
	if got := MarkedLocation(ReleasedMark("blobs/" + sum)); got != "blobs/"+sum {
		t.Fatalf("a mark is about %q", got)
	}
}

// An upload of content an older server stored lies beside it.
func TestAnUploadLiesBesideTheSharedCopy(t *testing.T) {
	t.Parallel()
	store := NewFS(t.TempDir())
	for _, location := range []string{"blobs/" + sum, UploadLocation(sum), ReleasedMark("blobs/" + sum)} {
		if _, err := store.Put(context.Background(), "ns", location, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	if all, err := store.List(context.Background(), "ns", ReleasedPrefix); err != nil || len(all) != 1 {
		t.Fatalf("marks %v, %v", all, err)
	}
}
