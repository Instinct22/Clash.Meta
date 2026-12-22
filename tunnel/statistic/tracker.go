package statistic

import (
	"io"
	"net"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"

	"github.com/gofrs/uuid/v5"
)

type Tracker interface {
	ID() string
	Close() error
	Info() *TrackerInfo
	C.Connection
}

// FirstResponseObserver is configured once, before the tunnel starts.
// A new proxy flow captures a launch-scoped callback, never a global current
// session on read. No destination, packet, or connection ID crosses the hook.
var FirstResponseObserver func() func()

// Capture before sniffing or dialing. A slow dial must not attach an old
// flow to the listener that happens to be active when it completes.
func CaptureFirstResponse(metadata *C.Metadata) func() {
	if FirstResponseObserver != nil && metadata.Type == C.TUN {
		return FirstResponseObserver()
	}
	return nil
}

type TrackerInfo struct {
	onResponse    func()
	UUID          uuid.UUID    `json:"id"`
	Metadata      *C.Metadata  `json:"metadata"`
	UploadTotal   atomic.Int64 `json:"upload"`
	DownloadTotal atomic.Int64 `json:"download"`
	Start         time.Time    `json:"start"`
	Chain         C.Chain      `json:"chains"`
	ProviderChain C.Chain      `json:"providerChains"`
	Rule          string       `json:"rule"`
	RulePayload   string       `json:"rulePayload"`
}

func (t *TrackerInfo) observeResponse(accounted, direct bool, capture []func()) {
	if len(capture) == 1 && capture[0] != nil && accounted && !direct &&
		t.Metadata.Type == C.TUN && t.Chain.Last() != "" && t.Chain.Last() != "DIRECT" {
		t.onResponse = sync.OnceFunc(capture[0])
	}
}

func (t *TrackerInfo) downloaded(n int64) {
	t.DownloadTotal.Add(n)
	if n > 0 && t.onResponse != nil && t.UploadTotal.Load() > 0 {
		t.onResponse()
	}
}

type tcpTracker struct {
	C.Conn `json:"-"`
	*TrackerInfo
	manager *Manager

	pushToManager bool `json:"-"`
	direct        bool `json:"-"`
}

func (tt *tcpTracker) ID() string {
	return tt.UUID.String()
}

func (tt *tcpTracker) Info() *TrackerInfo {
	return tt.TrackerInfo
}

func (tt *tcpTracker) Read(b []byte) (int, error) {
	n, err := tt.Conn.Read(b)
	download := int64(n)
	if tt.pushToManager {
		tt.manager.PushDownloaded(tt.direct, download)
	}
	tt.downloaded(download)
	return n, err
}

func (tt *tcpTracker) ReadBuffer(buffer *buf.Buffer) (err error) {
	// The caller may already have data in the buffer, including on EOF.
	before := buffer.Len()
	err = tt.Conn.ReadBuffer(buffer)
	download := int64(buffer.Len() - before)
	if download <= 0 {
		return
	}
	if tt.pushToManager {
		tt.manager.PushDownloaded(tt.direct, download)
	}
	tt.downloaded(download)
	return
}

func (tt *tcpTracker) UnwrapReader() (io.Reader, []N.CountFunc) {
	return tt.Conn, []N.CountFunc{func(download int64) {
		if tt.pushToManager {
			tt.manager.PushDownloaded(tt.direct, download)
		}
		tt.downloaded(download)
	}}
}

func (tt *tcpTracker) Write(b []byte) (int, error) {
	n, err := tt.Conn.Write(b)
	upload := int64(n)
	if tt.pushToManager {
		tt.manager.PushUploaded(tt.direct, upload)
	}
	tt.UploadTotal.Add(upload)
	return n, err
}

func (tt *tcpTracker) WriteBuffer(buffer *buf.Buffer) (err error) {
	upload := int64(buffer.Len())
	err = tt.Conn.WriteBuffer(buffer)
	// WriteBuffer reports no byte count on failure. Never infer a successful
	// upload (and hence a response) from the size of the attempted write.
	if err != nil {
		return
	}
	if tt.pushToManager {
		tt.manager.PushUploaded(tt.direct, upload)
	}
	tt.UploadTotal.Add(upload)
	return
}

func (tt *tcpTracker) UnwrapWriter() (io.Writer, []N.CountFunc) {
	return tt.Conn, []N.CountFunc{func(upload int64) {
		if tt.pushToManager {
			tt.manager.PushUploaded(tt.direct, upload)
		}
		tt.UploadTotal.Add(upload)
	}}
}

func (tt *tcpTracker) Close() error {
	tt.manager.Leave(tt)
	return tt.Conn.Close()
}

func (tt *tcpTracker) Upstream() any {
	return tt.Conn
}

func NewTCPTracker(conn C.Conn, manager *Manager, metadata *C.Metadata, rule C.Rule, uploadTotal int64, downloadTotal int64, pushToManager bool, capture ...func()) *tcpTracker {
	metadata.RemoteDst = conn.RemoteDestination()

	tt := &tcpTracker{
		Conn:    conn,
		manager: manager,
		TrackerInfo: &TrackerInfo{
			UUID:          utils.NewUUIDV4(),
			Start:         time.Now(),
			Metadata:      metadata,
			Chain:         conn.Chains(),
			ProviderChain: conn.ProviderChains(),
			Rule:          "",
			UploadTotal:   atomic.NewInt64(uploadTotal),
			DownloadTotal: atomic.NewInt64(downloadTotal),
		},
		pushToManager: pushToManager,
		direct:        IsDirect(conn.Chains().Last()),
	}

	if pushToManager {
		if uploadTotal > 0 {
			manager.PushUploaded(tt.direct, uploadTotal)
		}
		if downloadTotal > 0 {
			manager.PushDownloaded(tt.direct, downloadTotal)
		}
	}

	if rule != nil {
		tt.TrackerInfo.Rule = rule.RuleType().String()
		tt.TrackerInfo.RulePayload = rule.Payload()
	}

	tt.observeResponse(pushToManager, tt.direct, capture)
	manager.Join(tt)
	return tt
}

type udpTracker struct {
	C.PacketConn `json:"-"`
	*TrackerInfo
	manager *Manager

	pushToManager bool `json:"-"`
	direct        bool `json:"-"`
}

func (ut *udpTracker) ID() string {
	return ut.UUID.String()
}

func (ut *udpTracker) Info() *TrackerInfo {
	return ut.TrackerInfo
}

func (ut *udpTracker) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := ut.PacketConn.ReadFrom(b)
	download := int64(n)
	if ut.pushToManager {
		ut.manager.PushDownloaded(ut.direct, download)
	}
	ut.downloaded(download)
	return n, addr, err
}

func (ut *udpTracker) WaitReadFrom() (data []byte, put func(), addr net.Addr, err error) {
	data, put, addr, err = ut.PacketConn.WaitReadFrom()
	download := int64(len(data))
	if ut.pushToManager {
		ut.manager.PushDownloaded(ut.direct, download)
	}
	ut.downloaded(download)
	return
}

func (ut *udpTracker) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := ut.PacketConn.WriteTo(b, addr)
	upload := int64(n)
	if ut.pushToManager {
		ut.manager.PushUploaded(ut.direct, upload)
	}
	ut.UploadTotal.Add(upload)
	return n, err
}

func (ut *udpTracker) Close() error {
	ut.manager.Leave(ut)
	return ut.PacketConn.Close()
}

func (ut *udpTracker) Upstream() any {
	return ut.PacketConn
}

func NewUDPTracker(conn C.PacketConn, manager *Manager, metadata *C.Metadata, rule C.Rule, uploadTotal int64, downloadTotal int64, pushToManager bool, capture ...func()) *udpTracker {
	metadata.RemoteDst = conn.RemoteDestination()

	ut := &udpTracker{
		PacketConn: conn,
		manager:    manager,
		TrackerInfo: &TrackerInfo{
			UUID:          utils.NewUUIDV4(),
			Start:         time.Now(),
			Metadata:      metadata,
			Chain:         conn.Chains(),
			ProviderChain: conn.ProviderChains(),
			Rule:          "",
			UploadTotal:   atomic.NewInt64(uploadTotal),
			DownloadTotal: atomic.NewInt64(downloadTotal),
		},
		pushToManager: pushToManager,
		direct:        IsDirect(conn.Chains().Last()),
	}

	if pushToManager {
		if uploadTotal > 0 {
			manager.PushUploaded(ut.direct, uploadTotal)
		}
		if downloadTotal > 0 {
			manager.PushDownloaded(ut.direct, downloadTotal)
		}
	}

	if rule != nil {
		ut.TrackerInfo.Rule = rule.RuleType().String()
		ut.TrackerInfo.RulePayload = rule.Payload()
	}

	ut.observeResponse(pushToManager, ut.direct, capture)
	manager.Join(ut)
	return ut
}
