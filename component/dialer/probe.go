package dialer

import (
	"context"
	"errors"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
)

// ProbeFailure never retains addresses, interface names or raw errors.
type ProbeFailure struct {
	Stage, Kind string
	StageUs     int64
	Errno       int
}

type probeStep struct {
	ProbeFailure
	start time.Time
}

// ProbeTrace belongs to one cold transport. Publish immutable steps so the
// outer request can time out while the dial is still running. Parallel address
// attempts report the latest transition, each with its own start and error.
type ProbeTrace struct{ latest atomic.Pointer[probeStep] }
type probeKey struct{}

func (p *ProbeTrace) Context(ctx context.Context) context.Context {
	p.begin("pre_dial")
	return context.WithValue(ctx, probeKey{}, p)
}

func (p *ProbeTrace) begin(stage string) *probeStep {
	step := &probeStep{ProbeFailure: ProbeFailure{Stage: stage, Kind: "pending"}, start: time.Now()}
	p.latest.Store(step)
	return step
}

func (p *ProbeTrace) Snapshot() ProbeFailure {
	step := p.latest.Load()
	if step == nil {
		return ProbeFailure{}
	}
	result := step.ProbeFailure
	if result.Kind == "pending" {
		result.StageUs = time.Since(step.start).Microseconds()
	}
	return result
}

func (p *ProbeTrace) fail(step *probeStep, err error) {
	result := *step
	result.StageUs = time.Since(step.start).Microseconds()
	var errno syscall.Errno
	var dns *net.DNSError
	var network net.Error
	switch {
	case errors.As(err, &errno) && errno > 0 && errno <= 65535:
		result.Kind, result.Errno = "syscall", int(errno)
	case errors.Is(err, context.DeadlineExceeded):
		result.Kind = "deadline"
	case errors.Is(err, context.Canceled):
		result.Kind = "canceled"
	case errors.As(err, &network) && network.Timeout():
		result.Kind = "timeout"
	case errors.As(err, &dns):
		result.Kind = "dns"
	case errors.Is(err, ErrorNoIpAddress), errors.Is(err, resolver.ErrIPNotFound),
		errors.Is(err, iface.ErrAddrNotFound), errors.Is(err, iface.ErrIfaceNotFound):
		result.Kind = "no_address"
	default:
		result.Kind = "other"
	}
	p.latest.Store(&result)
}

// DialWithProbe sees typed errors before the outbound formats them. Attach
// the trace to a private dialer copy, never to the live pool or DNS subdials.
func DialWithProbe(ctx context.Context, d NetDialer, network, address string) (net.Conn, error) {
	p, _ := ctx.Value(probeKey{}).(*ProbeTrace)
	if p == nil {
		return d.DialContext(ctx, network, address)
	}
	native, ok := d.(Dialer)
	if !ok {
		return p.customDial(ctx, d, network, address)
	}
	step := p.begin("resolve")
	native.Opt.probe = p
	conn, err := native.DialContext(ctx, network, address)
	if err != nil && p.latest.Load() == step {
		p.fail(step, err)
	}
	return conn, err
}

func (p *ProbeTrace) customDial(ctx context.Context, d NetDialer, network, address string) (net.Conn, error) {
	step := p.begin("custom")
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		p.fail(step, err)
	}
	return conn, err
}

func (p *ProbeTrace) dialSocket(ctx context.Context, d *net.Dialer, network, address string) (net.Conn, error) {
	// Each d is private to one literal IP. This final control runs only after
	// socket creation, interface binding (including IP_UNICAST_IF) and hooks.
	bind := p.begin("bind")
	step := bind
	addControlToDialer(d, func(context.Context, string, string, syscall.RawConn) error {
		step = p.begin("connect")
		return nil
	})
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		// Windows also performs a local bind immediately before ConnectEx.
		var cause *os.SyscallError
		if errors.As(err, &cause) && cause.Syscall == "bind" {
			step = bind
		}
		p.fail(step, err)
	}
	return conn, err
}
