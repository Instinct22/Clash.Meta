// Package tcpoutcome reports one anonymous result per tunnel TCP retry loop.
package tcpoutcome

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"syscall"

	"github.com/metacubex/mihomo/component/loopback"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
)

type Observer struct {
	Enabled func() bool
	Count   func(direct bool, result string)
}

var observer atomic.Pointer[Observer]

// SetObserver installs an immutable observer or nil to disable observation.
func SetObserver(o *Observer) *Observer { return observer.Swap(o) }

type attempt struct {
	// Zero means no leaf selected. AdapterType starts at zero.
	leaf atomic.Int32
}
type attemptKey struct{}

// Loop belongs to one TCP handler. Only its per-attempt mark is shared
// with dial workers, which can outlive the attempt that started them.
type Loop struct {
	observer *Observer
	last     *attempt
	retried  bool
}

func Begin() Loop {
	return Loop{observer: observer.Load()}
}

func (l *Loop) enabled() bool {
	return l.observer != nil && l.observer.Enabled() && observer.Load() == l.observer
}

// WithAttempt gives each retry its own mark, even if a previous dial still
// has workers running. It never keeps metadata, names or connection IDs.
func (l *Loop) WithAttempt(ctx context.Context) context.Context {
	if !l.enabled() {
		l.observer = nil
		return ctx
	}
	l.retried = l.last != nil
	l.last = new(attempt)
	return context.WithValue(ctx, attemptKey{}, l.last)
}

// Mark records the first concrete adapter before it can dial a DNS server
// or a nested transport. Groups forward the context to the selected member.
func Mark(ctx context.Context, proxy C.ProxyAdapter) {
	a, _ := ctx.Value(attemptKey{}).(*attempt)
	if a == nil {
		return
	}
	kind := proxy.Type()
	switch kind {
	case C.Selector, C.Fallback, C.URLTest, C.LoadBalance:
		return
	}
	a.leaf.CompareAndSwap(0, int32(kind)+1)
}

func (l *Loop) Finish(err error) {
	if l.last == nil || !l.enabled() {
		return
	}
	kind := C.AdapterType(l.last.leaf.Load() - 1)
	l.observer.Count(kind == C.Direct, result(kind, l.retried, err))
}

func result(kind C.AdapterType, retried bool, err error) string {
	var dns *net.DNSError
	var timeout interface{ Timeout() bool }
	switch {
	case kind == C.Reject || kind == C.RejectDrop || errors.Is(err, loopback.ErrReject):
		return "rejected"
	case err == nil:
		if retried {
			return "recovered"
		}
		return "ok"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.As(err, &dns), errors.Is(err, resolver.ErrIPNotFound), errors.Is(err, resolver.ErrIPv6Disabled), errors.Is(err, resolver.ErrIPVersion):
		return "dns"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, syscall.ETIMEDOUT), winsock(err, 10060), errors.As(err, &timeout) && timeout.Timeout():
		return "timeout"
	case errors.Is(err, syscall.ECONNREFUSED), winsock(err, 10061):
		return "refused"
	case errors.Is(err, syscall.ECONNRESET), winsock(err, 10054):
		return "reset"
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH), winsock(err, 10065), winsock(err, 10051):
		return "unreachable"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrClosedPipe), errors.Is(err, net.ErrClosed):
		return "closed"
	}
	return "other"
}

// Winsock errors have different numbers than Go's POSIX compatibility constants.
func winsock(err error, code syscall.Errno) bool {
	return runtime.GOOS == "windows" && errors.Is(err, code)
}
