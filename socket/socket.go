// Package socket 包级 socket server:事件以消息回创建者(accept 出的连接归监听口的创建者),不做转发。
package socket

import (
	"bufio"
	"errors"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/fanyh/meshion/meshion"
)

const (
	defaultSocketMax = 65535
	writeWatchBytes  = 1 << 20
	batchBytes       = 1 << 20
	batchBuffers     = 256
	acceptBackoffMin = 5 * time.Millisecond
	acceptBackoffMax = time.Second
)

var Logger = log.New(os.Stderr, "[socket]", log.LstdFlags|log.Lmsgprefix|log.Lshortfile)

var (
	ErrTooLarge     = errors.New("socket: frame too large") // 读=对端声明超上限；写=载荷装不进方言，投递前同步报
	ErrNoConn       = errors.New("socket: no such conn")
	ErrSocketLimit  = errors.New("socket: global socket limit reached")
	ErrInvalidLimit = errors.New("socket: limit must be within 1..4294967295")
	ErrNoFramer     = errors.New("socket: framer required")
	ErrNoAddr       = errors.New("socket: config addr required")
	nextID          atomic.Uint64
	socketCount     atomic.Uint32 // 已预占未释放
	socketMax       atomic.Uint32
	slots           sync.Map
)

func init() { socketMax.Store(defaultSocketMax) }

type ConnID uint64

type (
	Open struct{ ID ConnID }
	Data struct {
		ID   ConnID
		Data []byte
	}
	// 每连接一次，不是最终释放；EOF 后仍可回写，业务须 Close。
	Closed struct{ ID ConnID }
	Error  struct { // 仅监听收摊，与 Closed 互斥
		ID  ConnID
		Err error
	}
)

func (Open) SocketEvent()   {}
func (Data) SocketEvent()   {}
func (Closed) SocketEvent() {}
func (Error) SocketEvent()  {}

type sock struct {
	id      ConnID
	cfg     Config
	framer  Framer
	closing atomic.Bool // 仅写入口关闭

	watchdog meshion.Handle

	ln net.Listener

	nc         net.Conn
	r          *bufio.Reader
	mu         sync.Mutex
	pending    []net.Buffers
	bytes      int64 // 含在途批次，仅观测
	watchBytes int64
	wake       chan struct{} // 容量 1，只合并唤醒
	done       chan struct{}
	ownerDone  <-chan struct{}           // 不重新查 Handle
	closeAt    atomic.Pointer[time.Time] // Close 的总期限
	dead       sync.Once
}

// SetMaxSockets 软上限：并发创建可短暂超额，降低不驱逐已有连接。
func SetMaxSockets(n int64) error {
	if n <= 0 || n > int64(^uint32(0)) {
		return ErrInvalidLimit
	}
	socketMax.Store(uint32(n))
	return nil
}

func Listen(cfg Config, framer Framer, watchdog meshion.Handle) (ConnID, error) {
	if err := cfg.check(); err != nil {
		return 0, err
	}
	if framer == nil {
		return 0, ErrNoFramer
	}
	ownerDone := meshion.Done(watchdog)
	select {
	case <-ownerDone:
		return 0, ErrNoConn
	default:
	}
	if !reserveSocket() {
		return 0, ErrSocketLimit
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		socketCount.Add(^uint32(0))
		return 0, err
	}
	s := &sock{
		id: ConnID(nextID.Add(1)), cfg: cfg, framer: framer, watchdog: watchdog,
		ln: ln, done: make(chan struct{}), ownerDone: ownerDone,
	}
	slots.Store(s.id, s)
	go s.acceptLoop()
	go s.watchOwner()
	return s.id, nil
}

func Connect(cfg Config, framer Framer, watchdog meshion.Handle) (ConnID, error) {
	if err := cfg.check(); err != nil {
		return 0, err
	}
	if framer == nil {
		return 0, ErrNoFramer
	}
	ownerDone := meshion.Done(watchdog)
	select {
	case <-ownerDone:
		return 0, ErrNoConn
	default:
	}
	if !reserveSocket() {
		return 0, ErrSocketLimit
	}
	nc, err := net.DialTimeout("tcp", cfg.Addr, cfg.timeout())
	if err != nil {
		socketCount.Add(^uint32(0))
		return 0, err
	}
	return newConn(nc, cfg, framer, watchdog, ownerDone)
}

// Write 入队即返；payload 写出前不可修改。
func Write(id ConnID, payload []byte) error {
	s := lookup(id)
	if s == nil || s.ln != nil {
		return ErrNoConn
	}
	bufs, err := s.framer.WriteFrame(payload)
	if err != nil {
		return err
	}
	var size int64
	for _, b := range bufs {
		size += int64(len(b))
	}
	s.mu.Lock()
	if s.closing.Load() {
		s.mu.Unlock()
		return ErrNoConn
	}
	wasEmpty := len(s.pending) == 0
	s.pending = append(s.pending, bufs)
	s.bytes += size
	bytes := s.bytes
	warn := bytes >= s.watchBytes
	if warn {
		s.watchBytes = bytes * 2
	}
	s.mu.Unlock()
	if wasEmpty {
		s.signal()
	}
	if warn {
		Logger.Printf(" write backlog: conn=%d queued_and_inflight_bytes=%d", s.id, bytes)
	}
	return nil
}

func Close(id ConnID) {
	s := lookup(id)
	if s == nil {
		return
	}
	if s.ln != nil {
		s.finish()
		return
	}
	if !s.closing.CompareAndSwap(false, true) {
		return
	}
	deadline := time.Now().Add(s.cfg.timeout())
	s.closeAt.Store(&deadline)
	_ = s.nc.SetWriteDeadline(deadline)
	_ = s.nc.SetReadDeadline(time.Now()) // 只解除阻塞读，写方向留给排空
	s.signal()
}

func reserveSocket() bool {
	if socketCount.Load() >= socketMax.Load() {
		return false
	}
	socketCount.Add(1) // 软限制，允许并发小幅超额
	return true
}

func newConn(nc net.Conn, cfg Config, framer Framer, watchdog meshion.Handle, ownerDone <-chan struct{}) (ConnID, error) {
	select {
	case <-ownerDone:
		_ = nc.Close()
		socketCount.Add(^uint32(0))
		return 0, ErrNoConn
	default:
	}
	s := &sock{
		id: ConnID(nextID.Add(1)), cfg: cfg, framer: framer, watchdog: watchdog, nc: nc,
		r: bufio.NewReader(nc), wake: make(chan struct{}, 1), done: make(chan struct{}),
		watchBytes: writeWatchBytes,
		ownerDone:  ownerDone,
	}
	slots.Store(s.id, s)
	if !s.notify(Open{ID: s.id}) {
		s.finish()
		return 0, ErrNoConn
	}
	go s.readLoop()
	go s.writeLoop()
	go s.watchOwner()
	return s.id, nil
}

func (s *sock) notify(msg any) bool {
	if err := meshion.Send(s.watchdog, msg); err != nil {
		Logger.Printf(" 事件无处投递（创建者已不在）: conn=%d %T", s.id, msg)
		return false
	}
	return true
}

// 能冒到 net.Listener 的临时错误只剩资源耗尽:EINTR/EAGAIN/ECONNABORTED 由 internal/poll 内部重试。
func temporaryAcceptError(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.ENOMEM)
}

// 5ms 倍增至 1s；无 reserve fd，靠退避避免 EMFILE 下 accept 空转。
func nextAcceptBackoff(d time.Duration) time.Duration {
	if d < acceptBackoffMin {
		return acceptBackoffMin
	}
	return min(d*2, acceptBackoffMax)
}

func (s *sock) acceptLoop() {
	defer s.finish()
	defer func() {
		if r := recover(); r != nil {
			Logger.Printf(" accept panic: addr=%v panic=%v", s.ln.Addr(), r)
		}
	}()
	var backoff time.Duration
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			if !s.closed() && temporaryAcceptError(err) {
				backoff = nextAcceptBackoff(backoff)
				Logger.Printf(" accept 临时错误, %v 后重试: addr=%v err=%v", backoff, s.ln.Addr(), err)
				select {
				case <-time.After(backoff):
					continue
				case <-s.done:
					return
				}
			}
			Logger.Printf(" accept 收摊: addr=%v err=%v", s.ln.Addr(), err)
			if !s.closed() {
				s.finish()
				s.notify(Error{ID: s.id, Err: err})
			}
			return
		}
		backoff = 0
		if s.closing.Load() {
			_ = nc.Close()
			return
		}
		if !reserveSocket() {
			_ = nc.Close()
			continue
		}
		if _, err := newConn(nc, s.cfg, s.framer, s.watchdog, s.ownerDone); err != nil {
			return
		}
	}
}

func (s *sock) watchOwner() {
	defer func() {
		if r := recover(); r != nil {
			Logger.Printf(" owner watch panic: id=%d panic=%v", s.id, r)
			s.finish()
		}
	}()
	select {
	case <-s.ownerDone:
		// 已 Close 的连接由写者按原总期限排空。
		if s.ln != nil || s.closeAt.Load() == nil {
			s.finish()
		}
	case <-s.done:
	}
}

func (s *sock) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			Logger.Printf(" conn=%d 读 panic: peer=%v panic=%v", s.id, s.nc.RemoteAddr(), r)
			s.finish()
		}
		// Closed 由唯一读循环发布，保证在所有 Data 之后；owner 拒收后 OnRelease 可能仍在回写，不抢先强关。
		s.notify(Closed{ID: s.id})
	}()
	for {
		data, err := s.framer.ReadFrame(s.r)
		if s.closing.Load() {
			return // Close 解除的读阻塞，不打断写侧排空
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				Logger.Printf(" conn=%d 读结束: peer=%v err=%v", s.id, s.nc.RemoteAddr(), err)
				s.finish()
			}
			return
		}
		if !s.notify(Data{ID: s.id, Data: data}) {
			return
		}
	}
}

func (s *sock) writeLoop() {
	defer s.finish()
	defer func() {
		if r := recover(); r != nil {
			Logger.Printf(" write panic: conn=%d panic=%v", s.id, r)
		}
	}()
	for {
		s.mu.Lock()
		batch := s.pending
		size := s.bytes // 上一批已归账
		s.pending = nil // 不能 [:0]：底层数组已交写者
		closing := s.closing.Load()
		s.mu.Unlock()
		if len(batch) == 0 {
			if closing {
				return
			}
			<-s.wake
			continue
		}
		if err := s.writeBatch(batch, size); err != nil {
			Logger.Printf(" conn=%d 写失败: err=%v", s.id, err)
			return
		}
	}
}

func (s *sock) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *sock) closed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *sock) writeBatch(batch []net.Buffers, size int64) error {
	defer func() {
		clear(batch)
		s.mu.Lock()
		if s.bytes != 0 { // finish 已归零则不再扣减
			s.bytes -= size
		}
		if s.bytes == 0 {
			s.watchBytes = writeWatchBytes
		}
		s.mu.Unlock()
	}()
	if len(batch) == 1 {
		return s.flush(batch[0])
	}
	var bufs net.Buffers
	var sizeOfBatch int64
	for _, frame := range batch {
		sizeOfFrame := frameLen(frame)
		if batchNeedsFlush(bufs, sizeOfBatch, sizeOfFrame, frame) {
			if err := s.flush(bufs); err != nil {
				return err
			}
			bufs = bufs[:0]
			sizeOfBatch = 0
		}
		bufs = append(bufs, frame...)
		sizeOfBatch += sizeOfFrame
	}
	if len(bufs) != 0 {
		return s.flush(bufs)
	}
	return nil
}

func frameLen(frame net.Buffers) (n int64) {
	for _, b := range frame {
		n += int64(len(b))
	}
	return n
}

func batchNeedsFlush(bufs net.Buffers, sizeOfBatch, sizeOfFrame int64, frame net.Buffers) bool {
	return len(bufs) != 0 && (sizeOfBatch+sizeOfFrame > batchBytes || len(bufs)+len(frame) > batchBuffers)
}

func (s *sock) flush(bufs net.Buffers) error {
	deadline := time.Now().Add(s.cfg.timeout())
	if at := s.closeAt.Load(); at != nil {
		deadline = *at
	}
	if err := s.nc.SetWriteDeadline(deadline); err != nil {
		return err
	}
	// 与 Close 设期限竞态：总期限须后写入。
	if at := s.closeAt.Load(); at != nil {
		if err := s.nc.SetWriteDeadline(*at); err != nil {
			return err
		}
	}
	_, err := bufs.WriteTo(s.nc)
	return err
}

func (s *sock) finish() {
	s.dead.Do(func() {
		s.closing.Store(true)
		slots.Delete(s.id)
		close(s.done)
		if s.ln != nil {
			_ = s.ln.Close()
		} else {
			_ = s.nc.Close()
			s.mu.Lock()
			s.pending = nil
			s.bytes = 0
			s.mu.Unlock()
			s.signal() // 唤醒空队列上的写者
		}
		socketCount.Add(^uint32(0))
	})
}

func lookup(id ConnID) *sock {
	v, ok := slots.Load(id)
	if !ok {
		return nil
	}
	return v.(*sock)
}
