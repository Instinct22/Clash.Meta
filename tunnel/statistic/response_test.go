package statistic

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/buf"
	C "github.com/metacubex/mihomo/constant"
)

func TestFirstResponseScope(t *testing.T) {
	old := FirstResponseObserver
	defer func() { FirstResponseObserver = old }()
	for _, tc := range []struct {
		kind            C.Type
		counted, direct bool
		chain           string
		sent, want      int64
	}{
		{C.TUN, true, false, "proxy", 1, 1},
		{C.TUN, true, true, "custom-direct", 1, 0},
		{C.TUN, true, false, "DIRECT", 1, 0},
		{C.TUN, false, false, "proxy", 1, 0},
		{C.TUN, true, false, "proxy", 0, 0},
		{C.INNER, true, false, "proxy", 1, 0},
		{C.HTTP, true, false, "proxy", 1, 0},
		{C.TUN, true, false, "", 1, 0},
	} {
		var got int64
		FirstResponseObserver = func() func() { return func() { got++ } }
		tr := &TrackerInfo{Metadata: &C.Metadata{Type: tc.kind}, Chain: C.Chain{tc.chain}}
		tr.observeResponse(tc.counted, tc.direct, []func(){CaptureFirstResponse(tr.Metadata)})
		tr.UploadTotal.Store(tc.sent)
		tr.downloaded(0)
		if got != 0 {
			t.Fatal("empty read")
		}
		tr.downloaded(4)
		tr.downloaded(5)
		if got != tc.want || tr.DownloadTotal.Load() != 9 {
			t.Fatalf("%+v callback count %d", tc, got)
		}
	}
}

func TestFirstResponseDialAcrossRestart(t *testing.T) {
	old := FirstResponseObserver
	defer func() { FirstResponseObserver = old }()
	first, second := 0, 0
	FirstResponseObserver = func() func() { return func() { first++ } }
	tr := &TrackerInfo{Metadata: &C.Metadata{Type: C.TUN}, Chain: C.Chain{"proxy"}}
	captured := CaptureFirstResponse(tr.Metadata)
	FirstResponseObserver = func() func() { return func() { second++ } }
	tr.observeResponse(true, false, []func(){captured})
	tr.downloaded(1)
	if first != 0 || second != 0 {
		t.Fatal("server first")
	}
	tr.UploadTotal.Store(2)
	tr.downloaded(1)
	if first != 1 || second != 0 {
		t.Fatal("bound to wrong dial")
	}
}

type responseConn struct {
	C.Conn
	socket net.Conn
}

func (c responseConn) Chains() C.Chain             { return C.Chain{"proxy", "group"} }
func (c responseConn) ProviderChains() C.Chain     { return nil }
func (c responseConn) RemoteDestination() string   { return "" }
func (c responseConn) Read(p []byte) (int, error)  { return c.socket.Read(p) }
func (c responseConn) Write(p []byte) (int, error) { return c.socket.Write(p) }
func (c responseConn) Close() error                { return c.socket.Close() }

func TestFirstResponseTCPExchange(t *testing.T) {
	old := FirstResponseObserver
	defer func() { FirstResponseObserver = old }()
	hits := 0
	FirstResponseObserver = func() func() { return func() { hits++ } }
	local, peer := net.Pipe()
	defer peer.Close()
	_ = local.SetDeadline(time.Now().Add(time.Second))
	tr := NewTCPTracker(responseConn{socket: local}, &Manager{}, &C.Metadata{Type: C.TUN}, nil, 0, 0, true, CaptureFirstResponse(&C.Metadata{Type: C.TUN}))
	defer tr.Close()
	go func() {
		var buf [1]byte
		if n, err := peer.Read(buf[:]); err == nil && n == 1 {
			_, _ = peer.Write(buf[:])
		}
	}()
	if n, err := tr.Write([]byte{7}); n != 1 || err != nil || hits != 0 {
		t.Fatal("write alone")
	}
	var buf [1]byte
	if n, err := tr.Read(buf[:]); n != 1 || err != nil || buf[0] != 7 || hits != 1 {
		t.Fatal("missing response")
	}
}

type responsePacket struct{ C.PacketConn }

func (c responsePacket) Chains() C.Chain           { return C.Chain{"proxy", "group"} }
func (c responsePacket) ProviderChains() C.Chain   { return nil }
func (c responsePacket) RemoteDestination() string { return "" }
func (c responsePacket) ReadFrom(p []byte) (int, net.Addr, error) {
	return copy(p, []byte{7}), nil, nil
}
func (c responsePacket) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	return []byte{7}, nil, nil, nil
}
func (c responsePacket) Close() error { return nil }
func TestFirstResponseUDPReadPaths(t *testing.T) {
	old := FirstResponseObserver
	defer func() { FirstResponseObserver = old }()
	for _, wait := range []bool{false, true} {
		hits := 0
		FirstResponseObserver = func() func() { return func() { hits++ } }
		tr := NewUDPTracker(responsePacket{}, &Manager{}, &C.Metadata{Type: C.TUN}, nil, 1, 0, true, CaptureFirstResponse(&C.Metadata{Type: C.TUN}))
		defer tr.Close()
		if wait {
			_, _, _, _ = tr.WaitReadFrom()
		} else {
			_, _, _ = tr.ReadFrom(make([]byte, 1))
		}
		if hits != 1 {
			t.Fatal("missing datagram")
		}
	}
}

type bufferedResponseConn struct {
	responseConn
	writeErr   error
	appendByte bool
}

func (c bufferedResponseConn) WriteBuffer(b *buf.Buffer) error {
	b.Release()
	return c.writeErr
}
func (c bufferedResponseConn) ReadBuffer(b *buf.Buffer) error {
	if c.appendByte {
		_, err := b.Write([]byte{7})
		return err
	}
	return io.EOF
}
func TestFirstResponseBufferedAccounting(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		writeErr                   error
		appendByte                 bool
		wantUp, wantDown, wantHits int64
	}{
		{"failed-write", io.ErrClosedPipe, true, 0, 1, 0},
		{"empty-read-with-prefix", nil, false, 1, 0, 0},
		{"successful-exchange", nil, true, 1, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits int64
			manager := &Manager{}
			conn := bufferedResponseConn{writeErr: tc.writeErr, appendByte: tc.appendByte}
			tr := NewTCPTracker(conn, manager, &C.Metadata{Type: C.TUN}, nil, 0, 0, true, func() { hits++ })
			defer manager.Leave(tr)
			if err := tr.WriteBuffer(buf.As([]byte{1})); err != tc.writeErr {
				t.Fatal(err)
			}
			b := buf.New()
			defer b.Release()
			if _, err := b.Write([]byte{2}); err != nil {
				t.Fatal(err)
			}
			err := tr.ReadBuffer(b)
			if (tc.appendByte && err != nil) || (!tc.appendByte && err != io.EOF) {
				t.Fatalf("read returned %v", err)
			}
			up, down := tr.UploadTotal.Load(), tr.DownloadTotal.Load()
			if hits != tc.wantHits || up != tc.wantUp || down != tc.wantDown || manager.uploadTotal.Load() != tc.wantUp || manager.downloadTotal.Load() != tc.wantDown {
				t.Fatalf("responses %d, bytes %d/%d, manager %d/%d", hits, up, down, manager.uploadTotal.Load(), manager.downloadTotal.Load())
			}
		})
	}
}
