package gun

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Simulate one stalled TCP dial shared by several streams. Closing a single
// waiter must unblock its reader before TCP connects, while its peer must
// still be able to use that same dial when the path returns.
func TestCloseWaitingStreamKeepsPeer(t *testing.T) {
	server := newEchoServer(t)
	var dials atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	delayed := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return dialTo(server.Addr().String())(ctx, network, addr)
	}
	client := NewClient(plainTransport(delayed), 1, 0, 0)
	defer client.Close()
	peer, err := client.Dial()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no dial")
	}
	waiting, err := client.Dial()
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := waiting.Read(make([]byte, 1)); result <- err }()
	_ = waiting.Close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("closed stream received data")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("closed stream still waits behind a shared TCP dial")
	}
	if got := client.Health().Streams; got != 1 {
		t.Fatalf("want 1 live stream, got %d", got)
	}
	unblock()
	_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := peer.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 5)
	if _, err := io.ReadFull(peer, data); err != nil || string(data) != "hello" {
		t.Fatalf("live peer did not recover: %v", err)
	}
	if dials.Load() != 1 {
		t.Fatalf("live peer needed %d dials", dials.Load())
	}
}

type responseBody struct {
	io.Reader
	ctx      context.Context
	observed bool
}

func (b *responseBody) Close() error {
	b.observed = b.ctx.Err() == context.Canceled
	return nil
}

func TestCloseCancelsStreamBeforeResponseBody(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := &responseBody{ctx: ctx}
	stream := &Conn{reader: body, cancelStream: cancel}
	if err := stream.Close(); err != nil || !body.observed {
		t.Fatalf("response closed without cancelling its pending request: %v", err)
	}
}
