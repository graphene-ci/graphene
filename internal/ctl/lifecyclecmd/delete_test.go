package lifecyclecmd

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"

	"github.com/graphene-ci/graphene/internal/ctl/cmdutil"
	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
	managementv1connect "github.com/graphene-ci/graphene/pkg/proto/management/v1/managementv1connect"
)

// door is the server's resources surface as the delete command sees it:
// what reading the record answers, and whether the delete was asked.
type door struct {
	managementv1connect.UnimplementedResourcesAPIHandler
	read   error
	phase  string
	delete int
}

func (d *door) Get(context.Context, *connect.Request[managementv1.GetRequest]) (*connect.Response[managementv1.GetResponse], error) {
	if d.read != nil {
		return nil, d.read
	}
	return connect.NewResponse(&managementv1.GetResponse{Resource: &managementv1.Resource{Ref: "stand/brick", Phase: d.phase}}), nil
}

func (d *door) Delete(context.Context, *connect.Request[managementv1.DeleteRequest]) (*connect.Response[managementv1.DeleteResponse], error) {
	d.delete++
	return connect.NewResponse(&managementv1.DeleteResponse{}), nil
}

// served is the door behind an HTTP listener, with a client config that
// points at it.
func served(t *testing.T, d *door) *cmdutil.Factory {
	t.Helper()
	route, handler := managementv1connect.NewResourcesAPIHandler(d)
	mux := http.NewServeMux()
	mux.Handle(route, handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("current: test\ncontexts:\n  test:\n    server: "+
		strings.TrimPrefix(srv.URL, "http://")+"\n    token: t\n    insecure: true\n"), 0o600))
	return &cmdutil.Factory{Config: path}
}

// captured sends the command's output to a file until the test ends.
func captured(t *testing.T) capturedOut {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "out")
	require.NoError(t, err)
	previous := cmdutil.Out
	cmdutil.Out = f
	t.Cleanup(func() {
		cmdutil.Out = previous
		_ = f.Close()
	})
	return capturedOut{t: t, f: f}
}

type capturedOut struct {
	t *testing.T
	f *os.File
}

func (c capturedOut) read() string {
	c.t.Helper()
	require.NoError(c.t, c.f.Sync())
	raw, err := os.ReadFile(c.f.Name())
	require.NoError(c.t, err)
	return string(raw)
}

// The delete reads the record first, to tell a person that it is already
// deleted or already finished. A record whose workflow tasks keep
// failing cannot be read, and that one must still be deletable: on
// production a stand that failed every task for six weeks refused its
// delete here, in the client, before the server was asked.
func TestDeleteGoesOnWhenTheRecordCannotBeAsked(t *testing.T) {
	unanswerable := connect.NewError(connect.CodeFailedPrecondition,
		errors.New("Unable to query workflow due to Workflow Task in failed state."))
	for _, tc := range []struct {
		name    string
		read    error
		phase   string
		delete  bool
		fails   bool
		missing bool
		says    string
	}{
		{name: "a record that cannot be asked: the door decides", read: unanswerable, delete: true, says: "deletion signaled"},
		{name: "a record whose question waited for its task and timed out", delete: true, says: "deletion signaled",
			read: connect.NewError(connect.CodeDeadlineExceeded, errors.New("context deadline exceeded"))},
		{name: "a live record", phase: "ready", delete: true, says: "deletion signaled"},
		{name: "already deleted", phase: phaseDeleted, says: "already deleted"},
		{name: "gone: said so, nothing asked", read: connect.NewError(connect.CodeNotFound, errors.New("gone")), fails: true, missing: true},
		{name: "the door cannot answer: reported, not deleted past",
			read: connect.NewError(connect.CodeUnavailable, errors.New("temporal is away")), fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &door{read: tc.read, phase: tc.phase}
			out := captured(t)
			err := runDelete(context.Background(), served(t, d), "stand/brick", false)
			if tc.fails {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tc.missing {
				var missing *cmdutil.NotFoundError
				require.ErrorAs(t, err, &missing)
			}
			said := out.read()
			require.Equal(t, tc.delete, d.delete == 1, "deletes asked: %d; said: %s", d.delete, said)
			if tc.says != "" {
				require.Contains(t, said, tc.says)
			}
		})
	}
}
