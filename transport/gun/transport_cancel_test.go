package gun

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/transport/vmess"
)

// A pending TCP dial can be detached from the HTTP request context.
// It must still stop with the transport or its probe deadline.
func TestTransportCancelsDetachedDial(t *testing.T) {
	for _, mode := range []string{"live-close", "probe-close", "probe-cancel"} {
		t.Run(mode, func(t *testing.T) {
			started, stopped := make(chan struct{}), make(chan struct{})
			dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
				close(started)
				<-ctx.Done()
				close(stopped)
				return nil, ctx.Err()
			}
			client := NewClient(plainTransport(dial), 1, 0, 0)
			defer client.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var stream net.Conn
			if mode == "live-close" {
				var err error
				stream, err = client.Dial()
				if err != nil {
					t.Fatal(err)
				}
			} else {
				stream, _ = client.DialProbe(ctx)
			}
			defer stream.Close()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("transport did not dial")
			}
			switch mode {
			case "live-close":
				_ = client.Close()
			case "probe-close":
				_ = stream.Close()
			case "probe-cancel":
				cancel()
			}
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("dial outlived its transport")
			}
		})
	}
}

func TestCloseWithPendingTLS(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	maker := func() *Transport {
		dial := func(context.Context, string, string) (net.Conn, error) { return a, nil }
		return NewTransport(dial, &vmess.TLSConfig{Host: "probe.test"}, &Config{Host: "probe.test"})
	}
	client := NewClient(maker, 1, 0, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn, trace := client.DialProbe(ctx)
	defer conn.Close()
	_ = b.SetReadDeadline(time.Now().Add(time.Second))
	var buf [4096]byte
	n, err := b.Read(buf[:])
	if n == 0 || err != nil || trace.Stage() != StageTCP {
		t.Fatalf("expected TLS client handshake after TCP, n=%d err=%v stage=%v", n, err, trace.Stage())
	}
	cancel()
	_, err = io.Copy(io.Discard, b)
	if err != nil {
		t.Fatalf("pending TLS did not release its pipe: %v", err)
	}
}

func TestClosedTransportDoesNotOpenNewSocket(t *testing.T) {
	tr := plainTransport(func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("dial function entered after transport was closed")
		return nil, nil
	})()
	_ = tr.Close()
	_, err := tr.transport.DialTLSContext(context.Background(), "tcp", "probe.test:443")
	if err != context.Canceled {
		t.Fatalf("expected canceled, got %v", err)
	}
}
