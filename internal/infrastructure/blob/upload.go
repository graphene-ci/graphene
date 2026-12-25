package blob

import (
	"crypto/sha256"
	"encoding/hex"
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

// Exclusive reports whether a location is exactly what UploadLocation
// makes. Bytes are removed on the strength of it and the location comes
// from the caller, so nothing that merely resembles one passes — a path
// that climbs out of it above all.
func Exclusive(location string) bool {
	sum, upload, ok := strings.Cut(strings.TrimPrefix(location, uploads), "/")
	if !ok || !strings.HasPrefix(location, uploads) || !isDigest(sum) {
		return false
	}
	parsed, err := uuid.Parse(upload)
	return err == nil && parsed.String() == upload
}

// Shared reports whether a location is the digest alone, "blobs/<sha256>",
// as servers before v0.2.72 stored uploads: several records may use it.
func Shared(location string) bool {
	sum, ok := strings.CutPrefix(location, "blobs/")
	return ok && isDigest(sum)
}

func isDigest(sum string) bool {
	raw, err := hex.DecodeString(sum)
	return err == nil && len(raw) == sha256.Size && strings.ToLower(sum) == sum
}

// ReleasedPrefix is where the marks of released shared locations lie.
const ReleasedPrefix = released

// ReleasedMark is the mark that a record using this shared location is
// gone; whoever knows every record decides when the bytes may follow.
func ReleasedMark(location string) string { return released + location }

// MarkedLocation is the location a mark is about.
func MarkedLocation(mark string) string { return strings.TrimPrefix(mark, released) }
