package s3

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/graphene-ci/graphene/internal/infrastructure/blob"
)

// A real S3 server, opt-in: GRAPHENE_S3_IT=<a MinIO image>. An upload lies
// beside the shared copy of the same content, an empty mark of a released
// location is kept and listed, and each is removed alone.
func TestSharedAndOwnLocationsAgainstS3(t *testing.T) {
	image := os.Getenv("GRAPHENE_S3_IT")
	if image == "" {
		t.Skip("set GRAPHENE_S3_IT to a MinIO image to run against a real S3 server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "-p", "127.0.0.1:0:9000", //nolint:gosec // the test drives the docker CLI with its own image
		"-e", "MINIO_ROOT_USER=itaccess", "-e", "MINIO_ROOT_PASSWORD=itsecret123", image, "server", "/data").Output()
	require.NoError(t, err)
	container := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "stop", container).Run() })         //nolint:gosec // stops the container this test started
	out, err = exec.CommandContext(ctx, "docker", "port", container, "9000").Output() //nolint:gosec // the id is docker's own answer
	require.NoError(t, err)
	var store *Store
	require.Eventually(t, func() bool {
		store, err = New(ctx, Options{Endpoint: strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0]), Bucket: "graphene", AccessKey: "itaccess", SecretKey: "itsecret123"})
		return err == nil
	}, 30*time.Second, 200*time.Millisecond, "the server never answered")

	sum := strings.Repeat("ab", 32)
	shared, own := "blobs/"+sum, blob.UploadLocation(sum)
	for location, body := range map[string]string{shared: "x", own: "x", blob.ReleasedMark(shared): ""} {
		_, err := store.Put(ctx, "ns", location, strings.NewReader(body))
		require.NoError(t, err, location)
	}
	marks, err := store.List(ctx, "ns", blob.ReleasedPrefix)
	require.NoError(t, err)
	require.Equal(t, []string{blob.ReleasedMark(shared)}, marks)
	require.NoError(t, store.Delete(ctx, "ns", blob.MarkedLocation(marks[0])))
	require.NoError(t, store.Delete(ctx, "ns", marks[0]))
	left, err := store.List(ctx, "ns", "")
	require.NoError(t, err)
	require.Equal(t, []string{own}, left)
}
