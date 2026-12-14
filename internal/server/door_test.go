package server

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/gopherex/xshutdown"
	"github.com/soheilhy/cmux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// testDoor is the server's door with a gRPC health service on its gRPC
// side and one handler on its HTTP side: enough to see what stays open.
func testDoor(t *testing.T) (*door, string) {
	t.Helper()
	root, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	m := cmux.New(root)
	d := &door{
		root:       root,
		mux:        m,
		grpc:       m.MatchWithWriters(cmux.HTTP2MatchHeaderFieldSendSettings("content-type", "application/grpc")),
		http:       m.Match(cmux.Any()),
		grpcServer: grpc.NewServer(),
		httpServer: &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ready"))
		}), ReadHeaderTimeout: time.Second},
	}
	grpc_health_v1.RegisterHealthServer(d.grpcServer, health.NewServer())
	group := xshutdown.New(context.Background())
	d.serve(group, func(error) {})
	t.Cleanup(func() {
		d.stopAccepting()
		d.close()
		_ = group.Stop()
	})
	return d, root.Addr().String()
}

// A stop closes the listeners first and the connections last. In between
// — the drain — nothing new connects, while what is connected goes on
// being served, new streams on it included: that is what lets an
// activity in flight finish and report through the door. Only close cuts
// what is still connected.
func TestDoorStopsAcceptingBeforeItCloses(t *testing.T) {
	t.Parallel()
	d, addr := testDoor(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	healthClient := grpc_health_v1.NewHealthClient(conn)
	var attempt int
	for {
		_, err = healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if err == nil {
			break
		}
		require.Less(t, attempt, 50, "the door never answered: %v", err)
		attempt++
		time.Sleep(20 * time.Millisecond)
	}
	// A stream open for as long as the connection is.
	watch, err := healthClient.Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = watch.Recv()
	require.NoError(t, err, "the stream's first status")

	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: false, MaxIdleConnsPerHost: 2,
	}}
	get := func() (int, error) {
		resp, err := client.Get("http://" + addr)
		if err != nil {
			return 0, err
		}
		// Read whole, or the client drops the connection instead of
		// keeping it for the next request.
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, nil
	}
	code, err := get()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)

	d.stopAccepting()

	// Nothing new connects…
	fresh, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err == nil {
		_ = fresh.Close()
	}
	require.Error(t, err, "the listeners are closed")
	_, err = (&http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}).Get("http://" + addr)
	require.Error(t, err)

	// …while what is connected is served, a new stream on it included.
	_, err = healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err, "a new stream on a connection that was open before the listeners closed")
	code, err = get()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)
	after := make(chan error, 1)
	go func() {
		_, err := watch.Recv()
		after <- err
	}()
	select {
	case err := <-after:
		require.NoError(t, err, "a stream open before the listeners closed is still open")
	case <-time.After(300 * time.Millisecond):
	}

	d.close()

	require.Eventually(t, func() bool {
		_, err := healthClient.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		return err != nil
	}, 5*time.Second, 20*time.Millisecond, "the door is closed for what was connected")
	select {
	case err := <-after:
		require.Error(t, err, "a stream ends when the door closes")
	case <-time.After(5 * time.Second):
		t.Fatal("the stream outlived the door")
	}
	_, err = get()
	require.Error(t, err)
}
