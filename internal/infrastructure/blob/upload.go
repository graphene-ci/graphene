package blob

import (
	"strings"

	"github.com/google/uuid"
)

// An artifact record deletes its bytes when it goes, so the bytes have to
// be its own. A location that is the digest alone is shared by everyone
// who uploads the same content — ten runs with one tuning file — and the
// first record to go took the file from the rest; an upload that raced
// with that removal lost its bytes as well. Every upload therefore gets a
// location of its own. The digest stays the content's identity, the
// location is only where this copy lies. The family is not "blobs/": there
// a digest names a file, and a filesystem has no room beside it for a
// directory of the same name.

const (
	uploads  = "artifacts/"
	released = "released/"
)

// UploadLocation is a new location for one upload of the content with this
// sha256: "artifacts/<sha256>/<upload>".
func UploadLocation(sum string) string { return uploads + sum + "/" + uuid.NewString() }

// Exclusive reports whether a location belongs to one upload. The others
// are of the form "blobs/<sha256>" and may be shared by several records.
func Exclusive(location string) bool {
	sum, upload, ok := strings.Cut(strings.TrimPrefix(location, uploads), "/")
	return strings.HasPrefix(location, uploads) && ok && sum != "" && upload != ""
}

// ReleasedPrefix is where the marks of released shared locations lie.
const ReleasedPrefix = released

// ReleasedMark is the mark that a record using this shared location is
// gone; whoever knows every record decides when the bytes may follow.
func ReleasedMark(location string) string { return released + location }

// MarkedLocation is the location a mark is about.
func MarkedLocation(mark string) string { return strings.TrimPrefix(mark, released) }
