package dialer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"syscall"
	"testing"
)

func TestColdProbeBinding(t *testing.T) {
	var trace ProbeTrace
	ctx := trace.Context(context.Background())
	if got := trace.Snapshot(); got.Stage != "pre_dial" || got.Kind != "pending" {
		t.Fatalf("unexpected initial state: %+v", got)
	}
	// Fail inside the existing hook. The last control must never run.
	socket := &net.Dialer{Control: func(string, string, syscall.RawConn) error {
		if got := trace.Snapshot(); got.Stage != "bind" || got.Kind != "pending" {
			t.Errorf("missing in-flight bind: %+v", got)
		}
		return fmt.Errorf("private interface: %w", syscall.Errno(10049))
	}}
	d := NewDialer(WithNetDialer(socket))
	_, err := DialWithProbe(ctx, d, "tcp", "127.0.0.1:443")
	got := trace.Snapshot()
	if !errors.Is(err, syscall.Errno(10049)) || got.Stage != "bind" || got.Kind != "syscall" || got.Errno != 10049 {
		t.Fatalf("lost socket error: %+v", got)
	}
	if d.Opt.probe != nil || socket.ControlContext != nil {
		t.Fatal("live dialer was changed by the probe")
	}
}

func TestColdProbeSafeCauses(t *testing.T) {
	for _, tc := range []struct {
		err   error
		kind  string
		errno int
	}{
		{os.NewSyscallError("connectex", syscall.Errno(10061)), "syscall", 10061},
		{syscall.Errno(65536), "other", 0},
		{context.DeadlineExceeded, "deadline", 0},
		{context.Canceled, "canceled", 0},
		{&net.DNSError{Name: "private.invalid", Err: "secret"}, "dns", 0},
		{&net.DNSError{IsTimeout: true}, "timeout", 0},
		{ErrorNoIpAddress, "no_address", 0},
		{errors.New("private.invalid and secret"), "other", 0},
	} {
		var trace ProbeTrace
		d := NetDialerFunc(func(context.Context, string, string) (net.Conn, error) {
			return nil, fmt.Errorf("private: %w", tc.err)
		})
		_, err := DialWithProbe(trace.Context(context.Background()), d, "tcp", "private.invalid:443")
		got := trace.Snapshot()
		if !errors.Is(err, tc.err) || got.Stage != "custom" || got.Kind != tc.kind || got.Errno != tc.errno {
			t.Errorf("%T: %+v", tc.err, got)
		}
	}
}

func TestColdProbeResolution(t *testing.T) {
	var trace ProbeTrace
	_, err := DialWithProbe(trace.Context(context.Background()), NewDialer(), "tcp", "missing-port")
	if got := trace.Snapshot(); err == nil || got.Stage != "resolve" || got.Kind != "other" {
		t.Fatalf("unexpected address failure: %+v", got)
	}
}

func TestColdProbeMissingInterface(t *testing.T) {
	if runtime.GOOS != "windows" && runtime.GOOS != "darwin" {
		t.Skip("interface names are resolved before socket creation on Windows and Darwin")
	}
	var trace ProbeTrace
	d := NewDialer(WithInterface("nonexistent-probe-test-interface"))
	_, err := DialWithProbe(trace.Context(context.Background()), d, "tcp", "127.0.0.1:443")
	if got := trace.Snapshot(); err == nil || got.Stage != "interface" || got.Kind != "no_address" {
		t.Fatalf("unexpected interface lookup: %+v", got)
	}
}
