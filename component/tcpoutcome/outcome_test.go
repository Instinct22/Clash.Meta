package tcpoutcome

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"syscall"
	"testing"

	"github.com/metacubex/mihomo/component/loopback"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
)

func TestResult(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{loopback.ErrReject, "rejected"},
		{context.Canceled, "cancelled"},
		{resolver.ErrIPNotFound, "dns"},
		{resolver.ErrIPv6Disabled, "dns"},
		{resolver.ErrIPVersion, "dns"},
		{&net.DNSError{Name: "private.test", IsTimeout: true}, "dns"},
		{errors.Join(syscall.ECONNREFUSED, context.DeadlineExceeded), "timeout"},
		{syscall.ETIMEDOUT, "timeout"},
		{syscall.ECONNREFUSED, "refused"},
		{syscall.ECONNRESET, "reset"},
		{syscall.ENETUNREACH, "unreachable"},
		{syscall.EHOSTUNREACH, "unreachable"},
		{io.EOF, "closed"},
		{net.ErrClosed, "closed"},
		{errors.New("timeout.example refused"), "other"},
	} {
		if got := result(C.Direct, true, fmt.Errorf("private: %w", tc.err)); got != tc.want {
			t.Errorf("%v = %s, want %s", tc.err, got, tc.want)
		}
	}
	if runtime.GOOS == "windows" {
		for code, want := range map[syscall.Errno]string{10060: "timeout", 10061: "refused", 10054: "reset", 10065: "unreachable", 10051: "unreachable"} {
			if got := result(C.Socks5, false, &net.OpError{Op: "dial", Err: code}); got != want {
				t.Errorf("%d = %s, want %s", code, got, want)
			}
		}
	}
}

type typedAdapter struct {
	C.ProxyAdapter
	kind C.AdapterType
}

func (a typedAdapter) Type() C.AdapterType { return a.kind }

func TestNestedDialsAndDisabledObserver(t *testing.T) {
	enabled := true
	var count int
	o := &Observer{Enabled: func() bool { return enabled }, Count: func(direct bool, result string) {
		count++
		if !direct || result != "timeout" {
			t.Errorf("unexpected outcome %v %q", direct, result)
		}
	}}
	defer SetObserver(SetObserver(o))
	loop := Begin()
	ctx := loop.WithAttempt(context.Background())
	for _, kind := range []C.AdapterType{C.Fallback, C.URLTest, C.Selector, C.LoadBalance, C.Direct} {
		Mark(ctx, typedAdapter{kind: kind})
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			Mark(ctx, typedAdapter{kind: C.Socks5})
		}()
	}
	loop.Finish(context.DeadlineExceeded)
	wg.Wait()
	enabled = false
	disabled := Begin()
	if disabled.WithAttempt(ctx) != ctx {
		t.Fatal("started observation with tracing off")
	}
	disabled.Finish(context.DeadlineExceeded)
	if count != 1 {
		t.Fatalf("got %d outcomes", count)
	}
}
