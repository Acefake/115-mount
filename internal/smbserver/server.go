package smbserver

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

// Config 配置本地回环 SMB 3.1.1 / 2.1 服务端。
type Config struct {
	ShareName string
	Username  string
	Password  string
	ReadOnly  bool
}

// Server 提供纯 Go 本地回环 SMB 3.1.1 / 2.1 服务，直连 vfs.FS 与 StagingStore。
type Server struct {
	fs      *vfs.FS
	uploads *upload.Queue
	cfg     Config

	serverGUID [16]byte
	startTime  time.Time

	ln        net.Listener
	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	connWg    sync.WaitGroup
	closed    bool
	matLocks  map[string]*matLockEntry
	matMu     sync.Mutex
	sessionID atomic.Uint64
	fileSeq   atomic.Uint64
}

type matLockEntry struct {
	mu   sync.Mutex
	refs int
}

// New 创建并初始化本地回环 SMB 服务端实例。
func New(fs *vfs.FS, uploads *upload.Queue, cfg Config) *Server {
	if strings.TrimSpace(cfg.ShareName) == "" {
		cfg.ShareName = "YM-DRIVE"
	}
	if strings.TrimSpace(cfg.Username) == "" {
		cfg.Username = "ymdrive"
	}
	s := &Server{
		fs:        fs,
		uploads:   uploads,
		cfg:       cfg,
		startTime: time.Now(),
		conns:     make(map[net.Conn]struct{}),
		matLocks:  make(map[string]*matLockEntry),
	}
	_, _ = rand.Read(s.serverGUID[:])
	s.sessionID.Store(0x1000)
	s.fileSeq.Store(0x100)
	return s
}

// Serve 在指定监听器上接受并处理本机回环 SMB 连接。
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if !isLoopbackConn(conn) {
			_ = conn.Close()
			continue
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(30 * time.Second)
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.connWg.Add(1)
		s.mu.Unlock()

		go s.serveConn(conn)
	}
}

// Close 停止监听、断开全部活跃 SMB 连接，并等待连接协程释放所有文件句柄（最长 3s）以防关机竞态。
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ln := s.ln
	active := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		active = append(active, c)
	}
	s.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	for _, c := range active {
		_ = c.Close()
	}
	done := make(chan struct{})
	go func() {
		s.connWg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
	return err
}

func isLoopbackConn(conn net.Conn) bool {
	if conn == nil || conn.RemoteAddr() == nil {
		return false
	}
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *Server) acquireMatLock(key string) func() {
	s.matMu.Lock()
	entry, ok := s.matLocks[key]
	if !ok {
		entry = &matLockEntry{}
		s.matLocks[key] = entry
	}
	entry.refs++
	s.matMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.matMu.Lock()
		entry.refs--
		if entry.refs <= 0 && s.matLocks[key] == entry {
			delete(s.matLocks, key)
		}
		s.matMu.Unlock()
	}
}

type smbSession struct {
	id            uint64
	challenge     [8]byte
	preauthHash   [64]byte
	signingKey    []byte
	signer        *smbSigner
	authenticated bool
	trees         map[uint32]*smbTree
}

type smbTree struct {
	id    uint32
	isIPC bool
	name  string
}

type smbHandle struct {
	mu            sync.Mutex
	id            fileID
	treeID        uint32
	vfsPath       string
	node          vfs.Node
	isDir         bool
	isWrite       bool
	stagedID      string
	localPath     string
	file          *os.File
	readerRel     func()
	materialized  bool
	dirty         bool
	deleteOnClose bool

	refs   int
	closed bool

	dirLoaded  bool
	dirPattern string
	dirEntries []provider.Entry
	dirCursor  int
}

type smbConn struct {
	srv      *Server
	conn     net.Conn
	writeMu  sync.Mutex
	stateMu  sync.RWMutex
	dialect  uint16
	preauth  [64]byte
	sessions map[uint64]*smbSession
	handles  map[fileID]*smbHandle
	treeSeq  uint32
	readSem  chan struct{}
	readWg   sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

const smbReadFrameHeaderLen = 4 + smb2HeaderSize + 16 // 84 字节：NetBIOS(4) + SMB2 头(64) + READ 响应固定体(16)

var smbFrameTierSizes = [4]int{
	smbReadFrameHeaderLen + (64 << 10),
	smbReadFrameHeaderLen + (256 << 10),
	smbReadFrameHeaderLen + (1 << 20),
	smbReadFrameHeaderLen + (4 << 20),
}

var smbFramePools = [4]sync.Pool{
	{New: func() any { b := make([]byte, smbFrameTierSizes[0]); return &b }},
	{New: func() any { b := make([]byte, smbFrameTierSizes[1]); return &b }},
	{New: func() any { b := make([]byte, smbFrameTierSizes[2]); return &b }},
	{New: func() any { b := make([]byte, smbFrameTierSizes[3]); return &b }},
}

func getSMBFrame(need int) (*[]byte, int) {
	for tier, sz := range smbFrameTierSizes {
		if need <= sz {
			bp := smbFramePools[tier].Get().(*[]byte)
			if cap(*bp) < need {
				b := make([]byte, sz)
				bp = &b
			}
			return bp, tier
		}
	}
	b := make([]byte, need)
	return &b, -1
}

func putSMBFrame(bp *[]byte, tier int) {
	if tier >= 0 && tier < len(smbFrameTierSizes) && bp != nil && cap(*bp) == smbFrameTierSizes[tier] {
		*bp = (*bp)[:smbFrameTierSizes[tier]]
		smbFramePools[tier].Put(bp)
	}
}

func (s *Server) serveConn(raw net.Conn) {
	ctx, cancel := context.WithCancel(context.Background())
	sc := &smbConn{
		srv:      s,
		conn:     raw,
		sessions: make(map[uint64]*smbSession),
		handles:  make(map[fileID]*smbHandle),
		readSem:  make(chan struct{}, 16),
		ctx:      ctx,
		cancel:   cancel,
	}
	defer func() {
		cancel()
		sc.readWg.Wait()
		sc.closeAllHandles()
		_ = raw.Close()
		s.mu.Lock()
		delete(s.conns, raw)
		s.mu.Unlock()
		s.connWg.Done()
	}()

	var hdr [4]byte
	readBuf := make([]byte, 0, 4096)
	for {
		if _, err := io.ReadFull(raw, hdr[:]); err != nil {
			return
		}
		if hdr[0] != 0x00 {
			// NetBIOS session keep-alive (0x85) 可直接忽略
			if hdr[0] == 0x85 {
				continue
			}
			return
		}
		pktLen := int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
		if pktLen < 4 || pktLen > (16<<20) {
			return
		}
		if cap(readBuf) < pktLen {
			readBuf = make([]byte, pktLen)
		} else {
			readBuf = readBuf[:pktLen]
		}
		pkt := readBuf
		if _, err := io.ReadFull(raw, pkt); err != nil {
			return
		}

		// 处理 SMB1 -> SMB2 升级握手（Windows net use 首包可能发 SMB1 NEGOTIATE）
		if bytes.HasPrefix(pkt, smb1ProtocolID) {
			resp := sc.handleSMB1Negotiate()
			if err := sc.writePacket(resp); err != nil {
				return
			}
			continue
		}

		h, ok := parseSMB2Header(pkt)
		if !ok {
			return
		}

		// 仅对独立非复合且指向只读句柄的 READ 请求并发派发（最多 16 路并发）；
		// 派发前在主循环内为句柄增加 refs 引用计数，避免紧随其后的 CLOSE 抢先关闭 FD 造成 INVALID_HANDLE。
		if h.Command == cmdRead && h.NextCommand == 0 && len(pkt) >= smb2HeaderSize+48 {
			fid := readFileID(pkt[smb2HeaderSize+16 : smb2HeaderSize+32])
			sc.stateMu.Lock()
			fh, ok := sc.handles[fid]
			canAsync := ok && !fh.isWrite && !fh.isDir
			if canAsync {
				fh.refs++
			}
			sc.stateMu.Unlock()
			if canAsync {
				sc.readSem <- struct{}{}
				sc.readWg.Add(1)
				if len(pkt) <= 128 {
					var reqInline [128]byte
					n := copy(reqInline[:], pkt)
					go func(rc [128]byte, rLen int, boundFH *smbHandle) {
						defer sc.readWg.Done()
						defer func() { <-sc.readSem }()
						defer sc.putHandleRef(boundFH)
						sc.serveAsyncRead(h, rc[:rLen], boundFH)
					}(reqInline, n, fh)
				} else {
					reqClone := append([]byte(nil), pkt...)
					go func(p []byte, boundFH *smbHandle) {
						defer sc.readWg.Done()
						defer func() { <-sc.readSem }()
						defer sc.putHandleRef(boundFH)
						sc.serveAsyncRead(h, p, boundFH)
					}(reqClone, fh)
				}
				continue
			}
		}

		resp := sc.handlePacket(pkt)
		if len(resp) > 0 {
			if err := sc.writePacket(resp); err != nil {
				return
			}
		}
		// 若单次大写入使 readBuf 膨胀超过 1 MiB，交由 GC 回收避免空闲连接常驻占内存（P4）。
		if cap(readBuf) > int(maxTransactSize) {
			readBuf = make([]byte, 0, 4096)
		}
	}
}

func (c *smbConn) writePacket(payload []byte) error {
	n := len(payload)
	if n <= 4096 {
		var stack [4 + 4096]byte
		stack[0] = 0x00
		stack[1] = byte(n >> 16)
		stack[2] = byte(n >> 8)
		stack[3] = byte(n)
		copy(stack[4:], payload)
		c.writeMu.Lock()
		_, err := c.conn.Write(stack[:4+n])
		c.writeMu.Unlock()
		return err
	}
	var hdr [4]byte
	hdr[0] = 0x00
	hdr[1] = byte(n >> 16)
	hdr[2] = byte(n >> 8)
	hdr[3] = byte(n)
	bufs := net.Buffers{hdr[:], payload}
	c.writeMu.Lock()
	_, err := bufs.WriteTo(c.conn)
	c.writeMu.Unlock()
	return err
}

func (c *smbConn) closeAllHandles() {
	c.stateMu.Lock()
	var toRelease []*smbHandle
	for fid, h := range c.handles {
		delete(c.handles, fid)
		h.closed = true
		if h.refs == 0 {
			toRelease = append(toRelease, h)
		}
	}
	c.stateMu.Unlock()
	for _, h := range toRelease {
		c.releaseHandle(h)
	}
}

func (c *smbConn) putHandleRef(fh *smbHandle) {
	c.stateMu.Lock()
	fh.refs--
	shouldRelease := fh.refs == 0 && fh.closed
	c.stateMu.Unlock()
	if shouldRelease {
		c.releaseHandle(fh)
	}
}

func (c *smbConn) serveAsyncRead(h smb2Header, msg []byte, fh *smbHandle) {
	c.stateMu.RLock()
	sess := c.sessions[h.SessionID]
	var signer *smbSigner
	authOK := sess != nil && sess.authenticated
	if authOK {
		signer = sess.signer
	}
	c.stateMu.RUnlock()

	sendSignedErr := func(status uint32) {
		resp := buildSMB2ErrorResponse(h, status, h.SessionID, h.TreeID)
		if signer != nil {
			signer.sign(resp)
		}
		_ = c.writePacket(resp)
	}

	if !authOK {
		_ = c.writePacket(buildSMB2ErrorResponse(h, statusUserSessionDeleted, h.SessionID, h.TreeID))
		return
	}
	if signer != nil {
		if h.Flags&smb2FlagSigned == 0 || !signer.verify(msg) {
			sendSignedErr(statusAccessDenied)
			return
		}
	}

	body := msg[smb2HeaderSize:]
	reqLen := binary.LittleEndian.Uint32(body[4:8])
	offset := binary.LittleEndian.Uint64(body[8:16])
	if fh.isDir {
		sendSignedErr(statusFileIsADirectory)
		return
	}
	if offset > math.MaxInt64 {
		sendSignedErr(statusEndOfFile)
		return
	}
	if reqLen > maxReadSize {
		reqLen = maxReadSize
	}
	if reqLen == 0 {
		var respBody [17]byte
		binary.LittleEndian.PutUint16(respBody[0:2], 17)
		respBody[2] = smb2HeaderSize + 16
		resp := buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody[:])
		if signer != nil {
			signer.sign(resp)
		}
		_ = c.writePacket(resp)
		return
	}

	bp, tier := getSMBFrame(smbReadFrameHeaderLen + int(reqLen))
	defer putSMBFrame(bp, tier)
	frame := *bp
	dst := frame[smbReadFrameHeaderLen : smbReadFrameHeaderLen+int(reqLen)]

	fh.mu.Lock()
	localFile := fh.file
	materialized := fh.materialized
	node := fh.node
	fh.mu.Unlock()

	var n int
	var err error
	if materialized && localFile != nil {
		fh.mu.Lock()
		if fh.file != nil {
			n, err = fh.file.ReadAt(dst, int64(offset))
		} else {
			err = io.EOF
		}
		fh.mu.Unlock()
		if errors.Is(err, io.EOF) && n > 0 {
			err = nil
		}
	} else {
		if int64(offset) >= node.Entry.Size {
			sendSignedErr(statusEndOfFile)
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, 60*time.Second)
		n, err = c.srv.fs.ReadAtNode(ctx, node, dst, int64(offset))
		cancel()
		if errors.Is(err, io.EOF) && n > 0 {
			err = nil
		}
	}

	if err != nil {
		if errors.Is(err, io.EOF) {
			sendSignedErr(statusEndOfFile)
			return
		}
		sendSignedErr(mapVFSError(err))
		return
	}
	if n == 0 {
		sendSignedErr(statusEndOfFile)
		return
	}

	pktLen := smb2HeaderSize + 16 + n
	frame[0] = 0x00
	frame[1] = byte(pktLen >> 16)
	frame[2] = byte(pktLen >> 8)
	frame[3] = byte(pktLen)
	writeSMB2ResponseHeader(frame[4:4+smb2HeaderSize], h, statusSuccess, h.SessionID, h.TreeID)
	clear(frame[4+smb2HeaderSize : smbReadFrameHeaderLen])
	binary.LittleEndian.PutUint16(frame[68:70], 17) // StructureSize
	frame[70] = smb2HeaderSize + 16                 // DataOffset = 80
	binary.LittleEndian.PutUint32(frame[72:76], uint32(n))
	if signer != nil {
		signer.sign(frame[4 : 4+pktLen])
	}
	c.writeMu.Lock()
	_, _ = c.conn.Write(frame[:4+pktLen])
	c.writeMu.Unlock()
}

type compoundState struct {
	sessionID  uint64
	treeID     uint32
	fileID     fileID
	hasFileID  bool
	lastStatus uint32
}

type dispatchedResp struct {
	data   []byte
	signer *smbSigner
}

func (c *smbConn) handlePacket(pkt []byte) []byte {
	var responses []dispatchedResp
	var cs compoundState
	off := 0
	for off < len(pkt) {
		var msg []byte
		h, ok := parseSMB2Header(pkt[off:])
		if !ok {
			break
		}
		if h.NextCommand > 0 {
			next := int(h.NextCommand)
			if off+next > len(pkt) || next < smb2HeaderSize {
				break
			}
			msg = pkt[off : off+next]
			off += next
		} else {
			msg = pkt[off:]
			off = len(pkt)
		}

		resp, signer := c.dispatchCommand(h, msg, &cs)
		if len(resp) > 0 {
			responses = append(responses, dispatchedResp{
				data:   resp,
				signer: signer,
			})
		}
	}
	if len(responses) == 0 {
		return nil
	}
	if len(responses) == 1 {
		r := responses[0]
		if r.signer != nil {
			r.signer.sign(r.data)
		}
		return r.data
	}

	// 组装 Compound 响应：除末条外每条 8 字节对齐并写入 NextCommand，再使用捕获的 signer 分别签名（兼容 CLOSE+LOGOFF）。
	var out bytes.Buffer
	for i, r := range responses {
		isLast := i == len(responses)-1
		chunk := r.data
		if !isLast {
			paddedLen := align8(len(r.data))
			chunk = make([]byte, paddedLen)
			copy(chunk, r.data)
			binary.LittleEndian.PutUint32(chunk[20:24], uint32(paddedLen))
		}
		if r.signer != nil {
			r.signer.sign(chunk)
		}
		out.Write(chunk)
	}
	return out.Bytes()
}

func (c *smbConn) dispatchCommand(h smb2Header, msg []byte, cs *compoundState) (resp []byte, signer *smbSigner) {
	related := h.Flags&smb2FlagRelatedOps != 0
	if related {
		if h.SessionID == 0 || h.SessionID == ^uint64(0) {
			h.SessionID = cs.sessionID
		}
		if h.TreeID == 0 || h.TreeID == ^uint32(0) {
			h.TreeID = cs.treeID
		}
	} else {
		cs.sessionID = h.SessionID
		cs.treeID = h.TreeID
		cs.hasFileID = false
		cs.lastStatus = statusSuccess
	}

	if h.Command == cmdNegotiate {
		return c.handleNegotiate(h, msg), nil
	}
	if h.Command == cmdSessionSetup {
		resp, signer = c.handleSessionSetup(h, msg)
		if len(resp) >= smb2HeaderSize {
			cs.sessionID = binary.LittleEndian.Uint64(resp[40:48])
		}
		return resp, signer
	}
	if h.Command == cmdCancel {
		return nil, nil
	}
	if h.Command == cmdEcho {
		c.stateMu.RLock()
		if sess := c.sessions[h.SessionID]; sess != nil && sess.authenticated {
			signer = sess.signer
		}
		c.stateMu.RUnlock()
		var body [4]byte
		binary.LittleEndian.PutUint16(body[0:2], 4)
		return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, body[:]), signer
	}

	// 校验已认证会话与强制入站签名（MS-SMB2 §3.3.5.2.4）
	c.stateMu.RLock()
	sess := c.sessions[h.SessionID]
	authOK := sess != nil && sess.authenticated
	if authOK {
		signer = sess.signer
	}
	c.stateMu.RUnlock()

	if !authOK {
		return buildSMB2ErrorResponse(h, statusUserSessionDeleted, h.SessionID, h.TreeID), nil
	}
	if signer != nil {
		if h.Flags&smb2FlagSigned == 0 || !signer.verify(msg) {
			return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID), signer
		}
	}

	switch h.Command {
	case cmdLogoff:
		resp = c.handleLogoff(h)
	case cmdTreeConnect:
		resp = c.handleTreeConnect(h, msg, sess)
		if len(resp) >= smb2HeaderSize && binary.LittleEndian.Uint32(resp[8:12]) == statusSuccess {
			cs.treeID = binary.LittleEndian.Uint32(resp[36:40])
		}
	case cmdTreeDisconnect:
		resp = c.handleTreeDisconnect(h, sess)
	case cmdCreate:
		resp = c.handleCreate(h, msg, sess, cs)
		if len(resp) >= smb2HeaderSize {
			st := binary.LittleEndian.Uint32(resp[8:12])
			cs.lastStatus = st
			if st != statusSuccess {
				cs.hasFileID = false
			}
		}
	case cmdClose:
		resp = c.handleClose(h, msg, cs)
	case cmdFlush:
		resp = c.handleFlush(h, msg, cs)
	case cmdRead:
		resp = c.handleRead(h, msg, cs)
	case cmdWrite:
		resp = c.handleWrite(h, msg, cs)
	case cmdLock:
		var body [4]byte
		binary.LittleEndian.PutUint16(body[0:2], 4)
		resp = buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, body[:])
	case cmdIoctl:
		resp = c.handleIoctl(h, msg)
	case cmdQueryDirectory:
		resp = c.handleQueryDirectory(h, msg, cs)
	case cmdChangeNotify:
		resp = buildSMB2ErrorResponse(h, statusNotSupported, h.SessionID, h.TreeID)
	case cmdQueryInfo:
		resp = c.handleQueryInfo(h, msg, cs)
	case cmdSetInfo:
		resp = c.handleSetInfo(h, msg, cs)
	default:
		resp = buildSMB2ErrorResponse(h, statusNotSupported, h.SessionID, h.TreeID)
	}
	return resp, signer
}

func (c *smbConn) handleSMB1Negotiate() []byte {
	req := smb2Header{
		Command:       cmdNegotiate,
		CreditRequest: 1,
		MessageID:     0,
	}
	return c.buildNegotiateResponse(req, dialectSMB2Any, false)
}

func (c *smbConn) handleNegotiate(h smb2Header, msg []byte) []byte {
	if len(msg) < smb2HeaderSize+36 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, 0, 0)
	}
	body := msg[smb2HeaderSize:]
	dialectCount := int(binary.LittleEndian.Uint16(body[2:4]))
	negCtxOff := int(binary.LittleEndian.Uint32(body[28:32]))
	negCtxCount := int(binary.LittleEndian.Uint16(body[32:34]))

	if 36+dialectCount*2 > len(body) {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, 0, 0)
	}
	has311, has302, has300, has210, has202 := false, false, false, false, false
	for i := 0; i < dialectCount; i++ {
		d := binary.LittleEndian.Uint16(body[36+i*2 : 38+i*2])
		switch d {
		case dialectSMB311:
			has311 = true
		case dialectSMB302:
			has302 = true
		case dialectSMB300:
			has300 = true
		case dialectSMB210:
			has210 = true
		case dialectSMB202:
			has202 = true
		}
	}

	clientSupportsSHA512 := false
	if has311 && negCtxCount > 0 && negCtxOff >= smb2HeaderSize && negCtxOff < len(msg) {
		pos := negCtxOff
		for i := 0; i < negCtxCount && pos+8 <= len(msg); i++ {
			ctxType := binary.LittleEndian.Uint16(msg[pos : pos+2])
			dataLen := int(binary.LittleEndian.Uint16(msg[pos+2 : pos+4]))
			pos += 8
			if pos+dataLen > len(msg) {
				break
			}
			if ctxType == negCtxPreauthIntegrity && dataLen >= 6 {
				algCount := int(binary.LittleEndian.Uint16(msg[pos : pos+2]))
				for j := 0; j < algCount && 4+j*2+2 <= dataLen; j++ {
					if binary.LittleEndian.Uint16(msg[pos+4+j*2:pos+6+j*2]) == hashAlgSHA512 {
						clientSupportsSHA512 = true
					}
				}
			}
			pos = align8(pos + dataLen)
		}
	}

	var chosen uint16
	switch {
	case has311 && clientSupportsSHA512:
		chosen = dialectSMB311
	case has302:
		chosen = dialectSMB302
	case has300:
		chosen = dialectSMB300
	case has210:
		chosen = dialectSMB210
	case has202:
		chosen = dialectSMB202
	default:
		return buildSMB2ErrorResponse(h, statusNotSupported, 0, 0)
	}

	c.stateMu.Lock()
	c.dialect = chosen
	if chosen == dialectSMB311 {
		c.preauth = [64]byte{}
		c.preauth = updatePreauthHash(c.preauth, msg)
	}
	c.stateMu.Unlock()

	resp := c.buildNegotiateResponse(h, chosen, chosen == dialectSMB311)

	if chosen == dialectSMB311 {
		c.stateMu.Lock()
		c.preauth = updatePreauthHash(c.preauth, resp)
		c.stateMu.Unlock()
	}
	return resp
}

func (c *smbConn) buildNegotiateResponse(req smb2Header, dialect uint16, with311Ctx bool) []byte {
	secBuf := buildSPNEGONegotiateHint()
	const fixedLen = 64
	secBufOff := uint16(smb2HeaderSize + fixedLen)

	var body bytes.Buffer
	fixed := make([]byte, fixedLen)
	binary.LittleEndian.PutUint16(fixed[0:2], 65) // StructureSize
	binary.LittleEndian.PutUint16(fixed[2:4], secModeSigningEnabled|secModeSigningRequired)
	binary.LittleEndian.PutUint16(fixed[4:6], dialect)
	copy(fixed[8:24], c.srv.serverGUID[:])
	binary.LittleEndian.PutUint32(fixed[24:28], capLargeMTU)
	binary.LittleEndian.PutUint32(fixed[28:32], maxTransactSize)
	binary.LittleEndian.PutUint32(fixed[32:36], maxReadSize)
	binary.LittleEndian.PutUint32(fixed[36:40], maxWriteSize)
	binary.LittleEndian.PutUint64(fixed[40:48], timeToFiletime(time.Now()))
	binary.LittleEndian.PutUint64(fixed[48:56], timeToFiletime(c.srv.startTime))
	binary.LittleEndian.PutUint16(fixed[56:58], secBufOff)
	binary.LittleEndian.PutUint16(fixed[58:60], uint16(len(secBuf)))

	var negCtxBuf []byte
	if with311Ctx {
		// NegotiateContextOffset 必须 8 字节对齐
		ctxStart := align8(smb2HeaderSize + fixedLen + len(secBuf))
		binary.LittleEndian.PutUint16(fixed[6:8], 1) // NegotiateContextCount
		binary.LittleEndian.PutUint32(fixed[60:64], uint32(ctxStart))

		var salt [32]byte
		_, _ = rand.Read(salt[:])
		ctxDataLen := 4 + 2 + len(salt) // HashAlgCount(2)+SaltLen(2)+Alg(2)+Salt(32)=38
		negCtxBuf = make([]byte, 8+ctxDataLen)
		binary.LittleEndian.PutUint16(negCtxBuf[0:2], negCtxPreauthIntegrity)
		binary.LittleEndian.PutUint16(negCtxBuf[2:4], uint16(ctxDataLen))
		// Reserved [4:8] = 0
		binary.LittleEndian.PutUint16(negCtxBuf[8:10], 1) // HashAlgorithmCount
		binary.LittleEndian.PutUint16(negCtxBuf[10:12], uint16(len(salt)))
		binary.LittleEndian.PutUint16(negCtxBuf[12:14], hashAlgSHA512)
		copy(negCtxBuf[14:], salt[:])
	}

	body.Write(fixed)
	body.Write(secBuf)
	if with311Ctx {
		pad := align8(smb2HeaderSize+body.Len()) - (smb2HeaderSize + body.Len())
		if pad > 0 {
			body.Write(make([]byte, pad))
		}
		body.Write(negCtxBuf)
	}
	return buildSMB2Response(req, statusSuccess, 0, 0, body.Bytes())
}

func (c *smbConn) handleSessionSetup(h smb2Header, msg []byte) ([]byte, *smbSigner) {
	if len(msg) < smb2HeaderSize+24 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, 0), nil
	}
	body := msg[smb2HeaderSize:]
	secOff := int(binary.LittleEndian.Uint16(body[12:14]))
	secLen := int(binary.LittleEndian.Uint16(body[14:16]))
	if secOff < smb2HeaderSize || secOff+secLen > len(msg) {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, 0), nil
	}
	secBuf := msg[secOff : secOff+secLen]

	ntlmMsg, wrappedSPNEGO, ok := extractNTLMSSP(secBuf)
	if !ok || len(ntlmMsg) < 12 {
		return buildSMB2ErrorResponse(h, statusLogonFailure, h.SessionID, 0), nil
	}
	msgType := binary.LittleEndian.Uint32(ntlmMsg[8:12])

	c.stateMu.Lock()
	dialect := c.dialect
	var sess *smbSession
	if h.SessionID != 0 {
		sess = c.sessions[h.SessionID]
	}
	if msgType == 1 {
		if sess == nil {
			sid := c.srv.sessionID.Add(1)
			sess = &smbSession{
				id:          sid,
				preauthHash: c.preauth,
				trees:       make(map[uint32]*smbTree),
			}
			c.sessions[sid] = sess
		}
		if dialect == dialectSMB311 {
			sess.preauthHash = updatePreauthHash(sess.preauthHash, msg)
		}
		challenge, type2, err := buildNTLMChallenge("YM-DRIVE", ntlmMsg)
		if err != nil {
			c.stateMu.Unlock()
			return buildSMB2ErrorResponse(h, statusLogonFailure, sess.id, 0), nil
		}
		sess.challenge = challenge
		outSec := type2
		if wrappedSPNEGO {
			outSec = buildSPNEGOChallenge(type2)
		}
		respBody := make([]byte, 8+len(outSec))
		binary.LittleEndian.PutUint16(respBody[0:2], 9) // StructureSize
		binary.LittleEndian.PutUint16(respBody[2:4], 0) // SessionFlags
		binary.LittleEndian.PutUint16(respBody[4:6], smb2HeaderSize+8)
		binary.LittleEndian.PutUint16(respBody[6:8], uint16(len(outSec)))
		copy(respBody[8:], outSec)

		resp := buildSMB2Response(h, statusMoreProcessingRequired, sess.id, 0, respBody)
		if dialect == dialectSMB311 {
			sess.preauthHash = updatePreauthHash(sess.preauthHash, resp)
		}
		c.stateMu.Unlock()
		return resp, nil
	}

	if msgType == 3 {
		if sess == nil {
			c.stateMu.Unlock()
			return buildSMB2ErrorResponse(h, statusUserSessionDeleted, h.SessionID, 0), nil
		}
		if dialect == dialectSMB311 {
			sess.preauthHash = updatePreauthHash(sess.preauthHash, msg)
		}
		challenge := sess.challenge
		preauth := sess.preauthHash
		c.stateMu.Unlock()

		sessionKey, err := verifyNTLMAuthenticate(ntlmMsg, challenge, c.srv.cfg.Username, c.srv.cfg.Password)
		if err != nil {
			c.stateMu.Lock()
			if cur := c.sessions[sess.id]; cur == sess && !cur.authenticated {
				delete(c.sessions, sess.id)
			}
			c.stateMu.Unlock()
			return buildSMB2ErrorResponse(h, statusLogonFailure, sess.id, 0), nil
		}

		var signingKey []byte
		switch {
		case dialect == dialectSMB311:
			signingKey = deriveSMB311SigningKey(sessionKey, preauth)
		case dialect >= dialectSMB300:
			signingKey = deriveSMB300SigningKey(sessionKey)
		default:
			signingKey = append([]byte(nil), sessionKey...)
		}
		signer := newSMBSigner(dialect, signingKey)

		c.stateMu.Lock()
		sess.signingKey = signingKey
		sess.signer = signer
		sess.authenticated = true
		c.stateMu.Unlock()

		var outSec []byte
		if wrappedSPNEGO {
			outSec = buildSPNEGOAcceptComplete()
		}
		respBody := make([]byte, 8+len(outSec))
		binary.LittleEndian.PutUint16(respBody[0:2], 9)
		binary.LittleEndian.PutUint16(respBody[2:4], 0)
		binary.LittleEndian.PutUint16(respBody[4:6], smb2HeaderSize+8)
		binary.LittleEndian.PutUint16(respBody[6:8], uint16(len(outSec)))
		copy(respBody[8:], outSec)

		resp := buildSMB2Response(h, statusSuccess, sess.id, 0, respBody)
		return resp, signer
	}

	c.stateMu.Unlock()
	return buildSMB2ErrorResponse(h, statusLogonFailure, h.SessionID, 0), nil
}

func (c *smbConn) handleLogoff(h smb2Header) []byte {
	c.stateMu.Lock()
	sess := c.sessions[h.SessionID]
	delete(c.sessions, h.SessionID)
	var toRelease []*smbHandle
	if sess != nil {
		for fid, fh := range c.handles {
			if _, ok := sess.trees[fh.treeID]; ok {
				delete(c.handles, fid)
				fh.closed = true
				if fh.refs == 0 {
					toRelease = append(toRelease, fh)
				}
			}
		}
	}
	c.stateMu.Unlock()
	for _, fh := range toRelease {
		c.releaseHandle(fh)
	}
	var body [4]byte
	binary.LittleEndian.PutUint16(body[0:2], 4)
	return buildSMB2Response(h, statusSuccess, h.SessionID, 0, body[:])
}

func (c *smbConn) handleTreeConnect(h smb2Header, msg []byte, sess *smbSession) []byte {
	if len(msg) < smb2HeaderSize+8 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, 0)
	}
	body := msg[smb2HeaderSize:]
	pathOff := int(binary.LittleEndian.Uint16(body[4:6]))
	pathLen := int(binary.LittleEndian.Uint16(body[6:8]))
	if pathOff < smb2HeaderSize || pathOff+pathLen > len(msg) {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, 0)
	}
	rawPath := decodeUTF16LE(msg[pathOff : pathOff+pathLen])
	// 提取末段共享名（形如 \\127.0.0.1\YM-DRIVE 或 \\127.0.0.1\IPC$）
	trimmed := strings.TrimRight(rawPath, `\`)
	idx := strings.LastIndex(trimmed, `\`)
	share := trimmed
	if idx >= 0 {
		share = trimmed[idx+1:]
	}

	isIPC := strings.EqualFold(share, "IPC$")
	if !isIPC && !strings.EqualFold(share, c.srv.cfg.ShareName) {
		return buildSMB2ErrorResponse(h, statusBadNetworkName, h.SessionID, 0)
	}

	c.stateMu.Lock()
	c.treeSeq++
	tid := c.treeSeq
	sess.trees[tid] = &smbTree{id: tid, isIPC: isIPC, name: share}
	c.stateMu.Unlock()

	var respBody [16]byte
	binary.LittleEndian.PutUint16(respBody[0:2], 16) // StructureSize
	if isIPC {
		respBody[2] = 0x02 // SMB2_SHARE_TYPE_PIPE
		binary.LittleEndian.PutUint32(respBody[4:8], 0x00000030)
		binary.LittleEndian.PutUint32(respBody[12:16], 0x001F01FF)
	} else {
		respBody[2] = 0x01 // SMB2_SHARE_TYPE_DISK
		binary.LittleEndian.PutUint32(respBody[4:8], 0x00000000) // ShareFlags: manual caching off
		binary.LittleEndian.PutUint32(respBody[8:12], 0x00000000)
		if c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly() {
			binary.LittleEndian.PutUint32(respBody[12:16], 0x001200A9)
		} else {
			binary.LittleEndian.PutUint32(respBody[12:16], 0x001F01FF)
		}
	}
	return buildSMB2Response(h, statusSuccess, h.SessionID, tid, respBody[:])
}

func (c *smbConn) handleTreeDisconnect(h smb2Header, sess *smbSession) []byte {
	c.stateMu.Lock()
	delete(sess.trees, h.TreeID)
	var toRelease []*smbHandle
	for fid, fh := range c.handles {
		if fh.treeID == h.TreeID {
			delete(c.handles, fid)
			fh.closed = true
			if fh.refs == 0 {
				toRelease = append(toRelease, fh)
			}
		}
	}
	c.stateMu.Unlock()
	for _, fh := range toRelease {
		c.releaseHandle(fh)
	}
	var body [4]byte
	binary.LittleEndian.PutUint16(body[0:2], 4)
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, body[:])
}

func (c *smbConn) resolveHandle(fid fileID, h smb2Header, cs *compoundState) (*smbHandle, bool) {
	if fid.isCompoundPlaceholder() && h.Flags&smb2FlagRelatedOps != 0 && cs.hasFileID {
		fid = cs.fileID
	}
	c.stateMu.RLock()
	fh, ok := c.handles[fid]
	c.stateMu.RUnlock()
	return fh, ok
}

func smbPathToVFS(raw string) (string, bool) {
	// 拒绝 Windows Alternate Data Streams (e.g. foo.mp4:Zone.Identifier)
	if strings.Contains(raw, ":") {
		return "", false
	}
	s := strings.ReplaceAll(raw, `\`, "/")
	s = strings.TrimLeft(s, "/")
	if s == "" {
		return "/", true
	}
	return vfs.CleanPath("/" + s), true
}

func (c *smbConn) handleCreate(h smb2Header, msg []byte, sess *smbSession, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+56 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	c.stateMu.RLock()
	tree := sess.trees[h.TreeID]
	c.stateMu.RUnlock()
	if tree == nil {
		return buildSMB2ErrorResponse(h, statusNetworkNameDeleted, h.SessionID, h.TreeID)
	}
	if tree.isIPC {
		return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
	}

	body := msg[smb2HeaderSize:]
	desiredAccess := binary.LittleEndian.Uint32(body[24:28])
	createDisp := binary.LittleEndian.Uint32(body[36:40])
	createOpts := binary.LittleEndian.Uint32(body[40:44])
	nameOff := int(binary.LittleEndian.Uint16(body[44:46]))
	nameLen := int(binary.LittleEndian.Uint16(body[46:48]))
	ctxOff := int(binary.LittleEndian.Uint32(body[48:52]))
	ctxLen := int(binary.LittleEndian.Uint32(body[52:56]))

	var rawName string
	if nameLen > 0 {
		if nameOff < smb2HeaderSize || nameOff+nameLen > len(msg) {
			return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
		}
		rawName = decodeUTF16LE(msg[nameOff : nameOff+nameLen])
	}

	// 检查客户端是否请求了 MxAc / QFid CreateContext
	wantMxAc, wantQFid := false, false
	if ctxLen > 0 && ctxOff >= smb2HeaderSize && ctxOff+ctxLen <= len(msg) {
		p := ctxOff
		end := ctxOff + ctxLen
		for p+16 <= end {
			next := int(binary.LittleEndian.Uint32(msg[p : p+4]))
			tagOff := int(binary.LittleEndian.Uint16(msg[p+4 : p+6]))
			tagLen := int(binary.LittleEndian.Uint16(msg[p+6 : p+8]))
			if p+tagOff+tagLen <= end {
				tag := string(msg[p+tagOff : p+tagOff+tagLen])
				if tag == "MxAc" {
					wantMxAc = true
				} else if tag == "QFid" {
					wantQFid = true
				}
			}
			if next == 0 {
				break
			}
			p += next
		}
	}

	vfsPath, validPath := smbPathToVFS(rawName)
	if !validPath {
		return buildSMB2ErrorResponse(h, statusObjectNameNotFound, h.SessionID, h.TreeID)
	}
	if vfsPath != "/" && vfs.IsOSProbePath(vfsPath) {
		return buildSMB2ErrorResponse(h, statusObjectNameNotFound, h.SessionID, h.TreeID)
	}

	readOnly := c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly()
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()

	node, resolveErr := c.srv.fs.Resolve(ctx, vfsPath)
	exists := resolveErr == nil
	if resolveErr != nil && !errors.Is(resolveErr, vfs.ErrNotFound) {
		return buildSMB2ErrorResponse(h, mapVFSError(resolveErr), h.SessionID, h.TreeID)
	}

	wantDir := createOpts&optDirectoryFile != 0
	wantFile := createOpts&optNonDirectoryFile != 0
	deleteOnClose := createOpts&optDeleteOnClose != 0

	var action uint32
	var fh *smbHandle

	if exists {
		if wantDir && !node.Entry.IsDir {
			return buildSMB2ErrorResponse(h, statusNotADirectory, h.SessionID, h.TreeID)
		}
		if wantFile && node.Entry.IsDir {
			return buildSMB2ErrorResponse(h, statusFileIsADirectory, h.SessionID, h.TreeID)
		}
		if createDisp == fileCreate {
			return buildSMB2ErrorResponse(h, statusObjectNameCollision, h.SessionID, h.TreeID)
		}

		if node.Entry.IsDir {
			action = fileActionOpened
			fh = &smbHandle{
				treeID:        h.TreeID,
				vfsPath:       vfsPath,
				node:          node,
				isDir:         true,
				deleteOnClose: deleteOnClose && !readOnly,
			}
		} else {
			needOverwrite := createDisp == fileOverwrite || createDisp == fileOverwriteIf || createDisp == fileSupersede
			wantWrite := needOverwrite || (desiredAccess&accessWriteMask != 0)
			if needOverwrite && readOnly {
				return buildSMB2ErrorResponse(h, statusMediaWriteProtected, h.SessionID, h.TreeID)
			}
			st := c.srv.fs.Staging()
			if st != nil && !readOnly && wantWrite {
				if needOverwrite {
					remoteID := node.Entry.ID
					if strings.HasPrefix(remoteID, "staged:") {
						remoteID = ""
					}
					se, f, err := st.CreateOrReplaceOpen(node.ParentCID, node.Entry.Name, remoteID, true)
					if err != nil {
						return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
					}
					if c.srv.uploads != nil {
						c.srv.uploads.CancelByStagedID(se.ID)
					}
					node.Entry = se.ToProviderEntry()
					action = fileActionOverwritten
					if createDisp == fileSupersede {
						action = fileActionSuperseded
					}
					fh = &smbHandle{
						treeID:        h.TreeID,
						vfsPath:       vfsPath,
						node:          node,
						isWrite:       true,
						stagedID:      se.ID,
						localPath:     se.LocalPath,
						file:          f,
						materialized:  true,
						dirty:         true,
						deleteOnClose: deleteOnClose,
					}
				} else {
					// 惰性写时复制：在真正 WRITE/Truncate 之前绝不拉取远端大文件；
					// 若已物化且正被上传/读者引用，BeginLazyCopy 已自动 CoW 到新版本路径。
					se, err := st.BeginLazyCopy(node.ParentCID, node.Entry.Name, node.Entry)
					if err != nil {
						return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
					}
					var f *os.File
					if se.Materialized {
						f, err = os.OpenFile(se.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
						if err != nil {
							st.CloseWriter(se.ID)
							return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
						}
					}
					action = fileActionOpened
					fh = &smbHandle{
						treeID:        h.TreeID,
						vfsPath:       vfsPath,
						node:          node,
						isWrite:       true,
						stagedID:      se.ID,
						localPath:     se.LocalPath,
						file:          f,
						materialized:  se.Materialized,
						deleteOnClose: deleteOnClose,
					}
				}
			} else {
				// 只读打开：若已物化于本地暂存则直接持有本地句柄，否则走远程 ChunkCache。
				action = fileActionOpened
				fh = &smbHandle{
					treeID:        h.TreeID,
					vfsPath:       vfsPath,
					node:          node,
					deleteOnClose: deleteOnClose && !readOnly,
				}
				if st != nil {
					if se, ok := st.Lookup(node.ParentCID, node.Entry.Name); ok && !se.Deleted && se.Materialized {
						if pinned, release, ok := st.OpenReader(se.ID); ok {
							if f, err := os.Open(pinned.LocalPath); err == nil {
								fh.stagedID = pinned.ID
								fh.localPath = pinned.LocalPath
								fh.readerRel = release
								fh.file = f
								fh.materialized = true
							} else {
								release()
							}
						}
					}
				}
			}
		}
	} else {
		// 目标不存在
		if createDisp == fileOpen || createDisp == fileOverwrite {
			return buildSMB2ErrorResponse(h, statusObjectNameNotFound, h.SessionID, h.TreeID)
		}
		if readOnly {
			return buildSMB2ErrorResponse(h, statusMediaWriteProtected, h.SessionID, h.TreeID)
		}
		parentNode, pErr := c.srv.fs.Resolve(ctx, path.Dir(vfsPath))
		if pErr != nil || !parentNode.Entry.IsDir {
			return buildSMB2ErrorResponse(h, statusObjectPathNotFound, h.SessionID, h.TreeID)
		}
		baseName := path.Base(vfsPath)
		if wantDir {
			cid, mkErr := c.srv.fs.Mkdir(ctx, vfsPath)
			if mkErr != nil {
				return buildSMB2ErrorResponse(h, mapVFSError(mkErr), h.SessionID, h.TreeID)
			}
			now := time.Now()
			action = fileActionCreated
			fh = &smbHandle{
				treeID:  h.TreeID,
				vfsPath: vfsPath,
				isDir:   true,
				node: vfs.Node{
					Path:      vfsPath,
					ParentCID: parentNode.Entry.ID,
					Entry: provider.Entry{
						ID:      cid,
						Name:    baseName,
						IsDir:   true,
						ModTime: now,
					},
				},
				deleteOnClose: deleteOnClose,
			}
		} else {
			st := c.srv.fs.Staging()
			if st == nil {
				return buildSMB2ErrorResponse(h, statusMediaWriteProtected, h.SessionID, h.TreeID)
			}
			se, f, err := st.CreateOrReplaceOpen(parentNode.Entry.ID, baseName, "", true)
			if err != nil {
				return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
			}
			action = fileActionCreated
			fh = &smbHandle{
				treeID:  h.TreeID,
				vfsPath: vfsPath,
				node: vfs.Node{
					Path:      vfsPath,
					ParentCID: parentNode.Entry.ID,
					Entry:     se.ToProviderEntry(),
				},
				isWrite:       true,
				stagedID:      se.ID,
				localPath:     se.LocalPath,
				file:          f,
				materialized:  true,
				dirty:         true,
				deleteOnClose: deleteOnClose,
			}
		}
	}

	seq := c.srv.fileSeq.Add(1)
	fh.id = fileID{Persistent: seq, Volatile: seq ^ 0x5A5A5A5A5A5A5A5A}
	c.stateMu.Lock()
	c.handles[fh.id] = fh
	c.stateMu.Unlock()

	cs.fileID = fh.id
	cs.hasFileID = true

	// 构造 CREATE 响应（88 字节固定头 + 可选 CreateContexts）
	var ctxBuf bytes.Buffer
	if wantMxAc || wantQFid {
		type ctxItem struct {
			tag  string
			data []byte
		}
		var items []ctxItem
		if wantMxAc {
			var d [8]byte
			binary.LittleEndian.PutUint32(d[0:4], statusSuccess)
			if readOnly {
				binary.LittleEndian.PutUint32(d[4:8], 0x001200A9)
			} else {
				binary.LittleEndian.PutUint32(d[4:8], 0x001F01FF)
			}
			items = append(items, ctxItem{tag: "MxAc", data: d[:]})
		}
		if wantQFid {
			var d [32]byte
			binary.LittleEndian.PutUint64(d[0:8], stableFileIndexPair(fh.node.Entry.ID, fh.vfsPath))
			binary.LittleEndian.PutUint64(d[8:16], 0x594D4452)
			items = append(items, ctxItem{tag: "QFid", data: d[:]})
		}
		for i, it := range items {
			// Name at +16 (4 bytes), Data at +24 (8-byte aligned)
			recLen := 24 + len(it.data)
			padded := align8(recLen)
			rec := make([]byte, padded)
			if i < len(items)-1 {
				binary.LittleEndian.PutUint32(rec[0:4], uint32(padded))
			}
			binary.LittleEndian.PutUint16(rec[4:6], 16) // NameOffset
			binary.LittleEndian.PutUint16(rec[6:8], uint16(len(it.tag)))
			binary.LittleEndian.PutUint16(rec[10:12], 24) // DataOffset
			binary.LittleEndian.PutUint32(rec[12:16], uint32(len(it.data)))
			copy(rec[16:], it.tag)
			copy(rec[24:], it.data)
			if i == len(items)-1 {
				ctxBuf.Write(rec[:recLen])
			} else {
				ctxBuf.Write(rec)
			}
		}
	}

	respLen := 88 + ctxBuf.Len()
	if ctxBuf.Len() == 0 {
		respLen = 89 // 至少 1 字节可变缓冲区以满足 StructureSize=89
	}
	respBody := make([]byte, respLen)
	binary.LittleEndian.PutUint16(respBody[0:2], 89) // StructureSize
	respBody[2] = 0                                 // OplockLevel = NONE
	binary.LittleEndian.PutUint32(respBody[4:8], action)
	ft := timeToFiletime(fh.node.Entry.ModTime)
	binary.LittleEndian.PutUint64(respBody[8:16], ft)
	binary.LittleEndian.PutUint64(respBody[16:24], ft)
	binary.LittleEndian.PutUint64(respBody[24:32], ft)
	binary.LittleEndian.PutUint64(respBody[32:40], ft)
	if !fh.isDir && fh.node.Entry.Size > 0 {
		binary.LittleEndian.PutUint64(respBody[40:48], allocationSize(fh.node.Entry.Size))
		binary.LittleEndian.PutUint64(respBody[48:56], uint64(fh.node.Entry.Size))
	}
	binary.LittleEndian.PutUint32(respBody[56:60], entryAttributes(fh.node.Entry, readOnly))
	writeFileID(respBody[64:80], fh.id)
	if ctxBuf.Len() > 0 {
		binary.LittleEndian.PutUint32(respBody[80:84], smb2HeaderSize+88)
		binary.LittleEndian.PutUint32(respBody[84:88], uint32(ctxBuf.Len()))
		copy(respBody[88:], ctxBuf.Bytes())
	}
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody)
}

func (c *smbConn) releaseHandle(fh *smbHandle) {
	fh.mu.Lock()
	if fh.file != nil {
		if fh.isWrite && fh.dirty {
			_ = fh.file.Sync()
		}
		_ = fh.file.Close()
		fh.file = nil
	}
	stagedID := fh.stagedID
	isWrite := fh.isWrite
	rel := fh.readerRel
	fh.readerRel = nil
	deleteOnClose := fh.deleteOnClose
	vfsPath := fh.vfsPath
	parentCID := fh.node.ParentCID
	baseName := fh.node.Entry.Name
	isDir := fh.isDir
	node := fh.node
	fh.mu.Unlock()

	st := c.srv.fs.Staging()
	if isWrite {
		if st != nil && stagedID != "" {
			if deleteOnClose {
				// 删除待决时不要触发后台上传，直接关闭写句柄并清理。
				st.CloseWriter(stagedID)
			} else if closedEntry, needUpload := st.CloseWriter(stagedID); needUpload && c.srv.uploads != nil {
				c.srv.uploads.EnqueueStaged(closedEntry, true)
			}
		}
	} else if rel != nil {
		rel()
	}

	if deleteOnClose && vfsPath != "/" && !(c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly()) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if isDir {
			if children, err := c.srv.fs.ListNode(ctx, node); err == nil && len(children) > 0 {
				return
			}
		}
		if st != nil {
			if isDir {
				for _, child := range st.RemoveByParentCID(node.Entry.ID) {
					if c.srv.uploads != nil {
						c.srv.uploads.CancelByStagedID(child.ID)
					}
				}
			} else if removed, ok := st.Remove(parentCID, baseName); ok {
				if c.srv.uploads != nil {
					c.srv.uploads.CancelByStagedID(removed.ID)
				}
				if removed.RemoteID == "" || strings.HasPrefix(removed.RemoteID, "staged:") {
					if _, remoteExists, err := c.srv.fs.API().LookupEntry(ctx, parentCID, baseName); err == nil && !remoteExists {
						return
					}
				}
			}
		}
		_ = c.srv.fs.Delete(ctx, vfsPath)
	}
}

func (c *smbConn) handleClose(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+24 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	flags := binary.LittleEndian.Uint16(body[2:4])
	fid := readFileID(body[8:24])
	if fid.isCompoundPlaceholder() && h.Flags&smb2FlagRelatedOps != 0 && cs.hasFileID {
		fid = cs.fileID
	}

	c.stateMu.Lock()
	fh, ok := c.handles[fid]
	shouldReleaseNow := false
	if ok {
		delete(c.handles, fid)
		fh.closed = true
		shouldReleaseNow = fh.refs == 0
	}
	c.stateMu.Unlock()
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}

	if shouldReleaseNow {
		c.releaseHandle(fh)
	}

	var respBody [60]byte
	binary.LittleEndian.PutUint16(respBody[0:2], 60)
	if flags&0x0001 != 0 { // SMB2_CLOSE_FLAG_POSTQUERY_ATTRIB
		binary.LittleEndian.PutUint16(respBody[2:4], 0x0001)
		ft := timeToFiletime(fh.node.Entry.ModTime)
		binary.LittleEndian.PutUint64(respBody[8:16], ft)
		binary.LittleEndian.PutUint64(respBody[16:24], ft)
		binary.LittleEndian.PutUint64(respBody[24:32], ft)
		binary.LittleEndian.PutUint64(respBody[32:40], ft)
		if !fh.isDir && fh.node.Entry.Size > 0 {
			binary.LittleEndian.PutUint64(respBody[40:48], allocationSize(fh.node.Entry.Size))
			binary.LittleEndian.PutUint64(respBody[48:56], uint64(fh.node.Entry.Size))
		}
		binary.LittleEndian.PutUint32(respBody[56:60], entryAttributes(fh.node.Entry, c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly()))
	}
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody[:])
}

func (c *smbConn) handleFlush(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+24 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	fh, ok := c.resolveHandle(readFileID(msg[smb2HeaderSize+8:smb2HeaderSize+24]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}
	fh.mu.Lock()
	if fh.file != nil && fh.isWrite {
		_ = fh.file.Sync()
	}
	fh.mu.Unlock()
	var body [4]byte
	binary.LittleEndian.PutUint16(body[0:2], 4)
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, body[:])
}

func (c *smbConn) handleRead(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+48 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	fh, ok := c.resolveHandle(readFileID(msg[smb2HeaderSize+16:smb2HeaderSize+32]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}
	return c.readFromHandle(h, msg, fh)
}

func (c *smbConn) readFromHandle(h smb2Header, msg []byte, fh *smbHandle) []byte {
	body := msg[smb2HeaderSize:]
	reqLen := binary.LittleEndian.Uint32(body[4:8])
	offset := binary.LittleEndian.Uint64(body[8:16])
	if fh.isDir {
		return buildSMB2ErrorResponse(h, statusFileIsADirectory, h.SessionID, h.TreeID)
	}
	if offset > math.MaxInt64 {
		return buildSMB2ErrorResponse(h, statusEndOfFile, h.SessionID, h.TreeID)
	}
	if reqLen > maxReadSize {
		reqLen = maxReadSize
	}
	if reqLen == 0 {
		var respBody [17]byte
		binary.LittleEndian.PutUint16(respBody[0:2], 17)
		respBody[2] = smb2HeaderSize + 16
		return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody[:])
	}

	fh.mu.Lock()
	localFile := fh.file
	materialized := fh.materialized
	node := fh.node
	fh.mu.Unlock()

	buf := make([]byte, reqLen)
	var n int
	var err error
	if materialized && localFile != nil {
		fh.mu.Lock()
		if fh.file != nil {
			n, err = fh.file.ReadAt(buf, int64(offset))
		} else {
			err = io.EOF
		}
		fh.mu.Unlock()
		if errors.Is(err, io.EOF) && n > 0 {
			err = nil
		}
	} else {
		if int64(offset) >= node.Entry.Size {
			return buildSMB2ErrorResponse(h, statusEndOfFile, h.SessionID, h.TreeID)
		}
		ctx, cancel := context.WithTimeout(c.ctx, 60*time.Second)
		n, err = c.srv.fs.ReadAtNode(ctx, node, buf, int64(offset))
		cancel()
		if errors.Is(err, io.EOF) && n > 0 {
			err = nil
		}
	}

	if err != nil {
		if errors.Is(err, io.EOF) {
			return buildSMB2ErrorResponse(h, statusEndOfFile, h.SessionID, h.TreeID)
		}
		return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
	}
	if n == 0 {
		return buildSMB2ErrorResponse(h, statusEndOfFile, h.SessionID, h.TreeID)
	}

	respBody := make([]byte, 16+n)
	binary.LittleEndian.PutUint16(respBody[0:2], 17) // StructureSize
	respBody[2] = smb2HeaderSize + 16               // DataOffset = 80
	binary.LittleEndian.PutUint32(respBody[4:8], uint32(n))
	copy(respBody[16:], buf[:n])
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody)
}

func (c *smbConn) ensureMaterialized(fh *smbHandle) error {
	fh.mu.Lock()
	if fh.materialized && fh.file != nil {
		fh.mu.Unlock()
		return nil
	}
	stagedID := fh.stagedID
	localPath := fh.localPath
	node := fh.node
	fh.mu.Unlock()

	st := c.srv.fs.Staging()
	if st == nil || stagedID == "" {
		return vfs.ErrReadOnly
	}

	unlock := c.srv.acquireMatLock(stagedID)
	defer unlock()

	if cur, ok := st.GetByID(stagedID); ok && cur.Materialized {
		f, err := os.OpenFile(cur.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		fh.mu.Lock()
		fh.file = f
		fh.localPath = cur.LocalPath
		fh.materialized = true
		fh.mu.Unlock()
		return nil
	}

	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	var writtenSize int64
	if node.Entry.Size > 0 && node.Entry.PickCode != "" {
		ctx, cancel := context.WithTimeout(c.ctx, 10*time.Minute)
		defer cancel()
		buf := make([]byte, 1<<20)
		var off int64
		for off < node.Entry.Size {
			n, rErr := c.srv.fs.ReadAtNode(ctx, node, buf, off)
			if n > 0 {
				if _, wErr := f.WriteAt(buf[:n], off); wErr != nil {
					_ = f.Close()
					_ = os.Remove(localPath)
					return wErr
				}
				off += int64(n)
			}
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					break
				}
				_ = f.Close()
				_ = os.Remove(localPath)
				return rErr
			}
			if n == 0 {
				break
			}
		}
		writtenSize = off
	}
	st.MarkMaterialized(stagedID, writtenSize)
	fh.mu.Lock()
	fh.file = f
	fh.materialized = true
	fh.mu.Unlock()
	return nil
}

func (c *smbConn) handleWrite(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+48 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	if c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly() {
		return buildSMB2ErrorResponse(h, statusMediaWriteProtected, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	dataOff := int(binary.LittleEndian.Uint16(body[2:4]))
	dataLen := int(binary.LittleEndian.Uint32(body[4:8]))
	rawOff := binary.LittleEndian.Uint64(body[8:16])
	fh, ok := c.resolveHandle(readFileID(body[16:32]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}
	if fh.isDir {
		return buildSMB2ErrorResponse(h, statusFileIsADirectory, h.SessionID, h.TreeID)
	}
	if !fh.isWrite {
		return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
	}
	if rawOff > math.MaxInt64 || dataLen < 0 || uint32(dataLen) > maxWriteSize {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	offset := int64(rawOff)
	if dataOff < smb2HeaderSize || dataOff+dataLen > len(msg) {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	if err := c.ensureMaterialized(fh); err != nil {
		return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
	}

	payload := msg[dataOff : dataOff+dataLen]
	fh.mu.Lock()
	// 若并发句柄触发了 CoW 截断切换到新版本路径，自动重绑 fh.file 防止写入旧孤儿文件（P1）。
	if st := c.srv.fs.Staging(); st != nil && fh.stagedID != "" {
		if curPath, ok := st.LocalPathByID(fh.stagedID); ok && curPath != "" && curPath != fh.localPath {
			if nf, oErr := os.OpenFile(curPath, os.O_CREATE|os.O_RDWR, 0o600); oErr == nil {
				if fh.file != nil {
					_ = fh.file.Close()
				}
				fh.file = nf
				fh.localPath = curPath
			}
		}
	}
	n, err := fh.file.WriteAt(payload, offset)
	if err == nil {
		fh.dirty = true
		if end := offset + int64(n); end > fh.node.Entry.Size {
			fh.node.Entry.Size = end
		}
		fh.node.Entry.ModTime = time.Now()
	}
	stagedID := fh.stagedID
	newSize := fh.node.Entry.Size
	fh.mu.Unlock()
	if err != nil {
		return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
	}
	if st := c.srv.fs.Staging(); st != nil && stagedID != "" {
		st.RecordWrite(stagedID, newSize)
	}

	var respBody [16]byte
	binary.LittleEndian.PutUint16(respBody[0:2], 17)
	binary.LittleEndian.PutUint32(respBody[4:8], uint32(n))
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody[:])
}

func (c *smbConn) handleQueryDirectory(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+32 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	infoClass := body[2]
	flags := body[3]
	fh, ok := c.resolveHandle(readFileID(body[8:24]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}
	if !fh.isDir {
		return buildSMB2ErrorResponse(h, statusNotADirectory, h.SessionID, h.TreeID)
	}

	nameOff := int(binary.LittleEndian.Uint16(body[24:26]))
	nameLen := int(binary.LittleEndian.Uint16(body[26:28]))
	outLimit := int(binary.LittleEndian.Uint32(body[28:32]))
	if outLimit > int(maxTransactSize) {
		outLimit = int(maxTransactSize)
	}
	var pattern string
	if nameLen > 0 && nameOff >= smb2HeaderSize && nameOff+nameLen <= len(msg) {
		pattern = decodeUTF16LE(msg[nameOff : nameOff+nameLen])
	}

	fh.mu.Lock()
	defer fh.mu.Unlock()

	firstCall := !fh.dirLoaded || flags&dirReopen != 0
	if firstCall {
		ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
		children, err := c.srv.fs.ListNode(ctx, fh.node)
		cancel()
		if err != nil {
			return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
		}
		if pattern == "" {
			pattern = "*"
		}
		fh.dirPattern = pattern
		var matched []provider.Entry
		dot := provider.Entry{ID: fh.node.Entry.ID + "/.", Name: ".", IsDir: true, ModTime: fh.node.Entry.ModTime}
		dotdot := provider.Entry{ID: fh.node.Entry.ID + "/..", Name: "..", IsDir: true, ModTime: fh.node.Entry.ModTime}
		if matchSMBPattern(pattern, ".") {
			matched = append(matched, dot)
		}
		if matchSMBPattern(pattern, "..") {
			matched = append(matched, dotdot)
		}
		for _, ch := range children {
			if matchSMBPattern(pattern, ch.Name) {
				matched = append(matched, ch)
			}
		}
		fh.dirEntries = matched
		fh.dirCursor = 0
		fh.dirLoaded = true
	} else if flags&dirRestartScans != 0 {
		fh.dirCursor = 0
	}

	if fh.dirCursor >= len(fh.dirEntries) {
		if firstCall && len(fh.dirEntries) == 0 {
			return buildSMB2ErrorResponse(h, statusNoSuchFile, h.SessionID, h.TreeID)
		}
		// 枚举完毕后释放缓存切片，避免长期打开的目录句柄持续占用内存。
		fh.dirEntries = nil
		return buildSMB2ErrorResponse(h, statusNoMoreFiles, h.SessionID, h.TreeID)
	}

	readOnly := c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly()
	single := flags&dirReturnSingleEntry != 0

	initCap := outLimit
	if initCap > 64<<10 {
		initCap = 64 << 10
	}
	const hdrLen = smb2HeaderSize + 8
	out := make([]byte, hdrLen, hdrLen+initCap)
	prevStart := -1
	count := 0
	for fh.dirCursor < len(fh.dirEntries) {
		entryStart := len(out)
		var padLen int
		if prevStart >= 0 {
			aligned := align8(entryStart - hdrLen)
			padLen = aligned - (entryStart - hdrLen)
			entryStart = hdrLen + aligned
			for i := 0; i < padLen; i++ {
				out = append(out, 0)
			}
		}
		var supported bool
		out, supported = appendDirEntry(out, infoClass, fh.dirEntries[fh.dirCursor], readOnly)
		if !supported {
			return buildSMB2ErrorResponse(h, statusNotSupported, h.SessionID, h.TreeID)
		}
		dataBytes := len(out) - hdrLen
		if dataBytes > outLimit {
			if count == 0 {
				return buildSMB2ErrorResponse(h, statusBufferTooSmall, h.SessionID, h.TreeID)
			}
			// 回滚本条及其对齐填充，保持上一条 NextEntryOffset 为 0。
			out = out[:len(out)-(len(out)-entryStart)-padLen]
			break
		}
		if prevStart >= 0 {
			binary.LittleEndian.PutUint32(out[prevStart:prevStart+4], uint32(entryStart-prevStart))
		}
		prevStart = entryStart
		count++
		fh.dirCursor++
		if single {
			break
		}
	}

	writeSMB2ResponseHeader(out[:smb2HeaderSize], h, statusSuccess, h.SessionID, h.TreeID)
	binary.LittleEndian.PutUint16(out[smb2HeaderSize:smb2HeaderSize+2], 9)
	binary.LittleEndian.PutUint16(out[smb2HeaderSize+2:smb2HeaderSize+4], smb2HeaderSize+8)
	binary.LittleEndian.PutUint32(out[smb2HeaderSize+4:smb2HeaderSize+8], uint32(len(out)-hdrLen))
	return out
}

func (c *smbConn) handleQueryInfo(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+40 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	infoType := body[2]
	infoClass := body[3]
	outLimit := int(binary.LittleEndian.Uint32(body[4:8]))
	fh, ok := c.resolveHandle(readFileID(body[24:40]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}

	readOnly := c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly()
	var data []byte
	var st uint32

	switch infoType {
	case infoTypeFile:
		fh.mu.Lock()
		entry := fh.node.Entry
		smbPath := fh.vfsPath
		delPending := fh.deleteOnClose
		fh.mu.Unlock()
		data, st = encodeFileInfo(infoClass, smbPath, entry, delPending, readOnly)
	case infoTypeFilesystem:
		ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
		sp, _ := c.srv.fs.API().Space(ctx)
		cancel()
		data, st = encodeFilesystemInfo(infoClass, c.srv.cfg.ShareName, sp)
	case infoTypeSecurity:
		data = minimalSecurityDescriptor()
		st = statusSuccess
	default:
		st = statusNotSupported
	}

	if st != statusSuccess {
		return buildSMB2ErrorResponse(h, st, h.SessionID, h.TreeID)
	}
	if outLimit > 0 && len(data) > outLimit {
		// Windows 常用短缓冲区探测所需长度（尤其是 SecurityDescriptor）
		respBody := make([]byte, 8+outLimit)
		binary.LittleEndian.PutUint16(respBody[0:2], 9)
		binary.LittleEndian.PutUint16(respBody[2:4], smb2HeaderSize+8)
		binary.LittleEndian.PutUint32(respBody[4:8], uint32(outLimit))
		copy(respBody[8:], data[:outLimit])
		return buildSMB2Response(h, statusBufferOverflow, h.SessionID, h.TreeID, respBody)
	}

	respBody := make([]byte, 8+len(data))
	binary.LittleEndian.PutUint16(respBody[0:2], 9)
	binary.LittleEndian.PutUint16(respBody[2:4], smb2HeaderSize+8)
	binary.LittleEndian.PutUint32(respBody[4:8], uint32(len(data)))
	copy(respBody[8:], data)
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody)
}

func (c *smbConn) handleSetInfo(h smb2Header, msg []byte, cs *compoundState) []byte {
	if len(msg) < smb2HeaderSize+32 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	if c.srv.cfg.ReadOnly || c.srv.fs.ReadOnly() {
		return buildSMB2ErrorResponse(h, statusMediaWriteProtected, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	infoType := body[2]
	infoClass := body[3]
	bufLen := int(binary.LittleEndian.Uint32(body[4:8]))
	bufOff := int(binary.LittleEndian.Uint16(body[8:10]))
	fh, ok := c.resolveHandle(readFileID(body[16:32]), h, cs)
	if !ok {
		return buildSMB2ErrorResponse(h, statusInvalidHandle, h.SessionID, h.TreeID)
	}
	if bufLen < 0 || bufOff < smb2HeaderSize || bufOff+bufLen > len(msg) {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	inBuf := msg[bufOff : bufOff+bufLen]

	if infoType != infoTypeFile {
		var resp [2]byte
		binary.LittleEndian.PutUint16(resp[0:2], 2)
		return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, resp[:])
	}

	switch infoClass {
	case fileBasicInformation: // 4
		if len(inBuf) >= 32 {
			lastWrite := binary.LittleEndian.Uint64(inBuf[16:24])
			if t := filetimeToTime(lastWrite); !t.IsZero() {
				fh.mu.Lock()
				fh.node.Entry.ModTime = t
				pCID := fh.node.ParentCID
				name := fh.node.Entry.Name
				fh.mu.Unlock()
				if st := c.srv.fs.Staging(); st != nil {
					st.SetModTime(pCID, name, t)
				}
			}
		}

	case fileDispositionInformation: // 13
		if len(inBuf) >= 1 {
			wantDel := inBuf[0] != 0
			if wantDel && fh.isDir {
				ctx, cancel := context.WithTimeout(c.ctx, 15*time.Second)
				children, err := c.srv.fs.ListNode(ctx, fh.node)
				cancel()
				if err != nil {
					return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
				}
				if len(children) > 0 {
					return buildSMB2ErrorResponse(h, statusDirectoryNotEmpty, h.SessionID, h.TreeID)
				}
			}
			fh.mu.Lock()
			fh.deleteOnClose = wantDel
			fh.mu.Unlock()
		}

	case fileDispositionInfoEx: // 64
		if len(inBuf) >= 4 {
			flags := binary.LittleEndian.Uint32(inBuf[0:4])
			wantDel := flags&0x00000001 != 0
			if wantDel && fh.isDir {
				ctx, cancel := context.WithTimeout(c.ctx, 15*time.Second)
				children, err := c.srv.fs.ListNode(ctx, fh.node)
				cancel()
				if err != nil {
					return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
				}
				if len(children) > 0 {
					return buildSMB2ErrorResponse(h, statusDirectoryNotEmpty, h.SessionID, h.TreeID)
				}
			}
			fh.mu.Lock()
			fh.deleteOnClose = wantDel
			fh.mu.Unlock()
		}

	case fileEndOfFileInformation, fileAllocationInformation: // 20, 19
		if len(inBuf) < 8 {
			return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
		}
		newSize := int64(binary.LittleEndian.Uint64(inBuf[0:8]))
		if infoClass == fileAllocationInformation {
			// Allocation 预分配不强制截断内容
			break
		}
		if newSize < 0 {
			return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
		}
		if !fh.isWrite {
			return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
		}
		if newSize > 0 {
			if err := c.ensureMaterialized(fh); err != nil {
				return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
			}
		}
		fh.mu.Lock()
		stagedID := fh.stagedID
		fh.mu.Unlock()

		var unlockMat func()
		if stagedID != "" {
			unlockMat = c.srv.acquireMatLock(stagedID)
			defer unlockMat()
		}

		if st := c.srv.fs.Staging(); st != nil && stagedID != "" {
			// 先交由 StagingStore 执行截断或 CoW 新版本路径，避免破坏在途上传快照；若路径切换则重新绑定 fh.file。
			updated, err := st.RecordTruncate(stagedID, newSize)
			if err != nil {
				return buildSMB2ErrorResponse(h, mapVFSError(err), h.SessionID, h.TreeID)
			}
			fh.mu.Lock()
			if fh.file == nil || fh.localPath != updated.LocalPath {
				if fh.file != nil {
					_ = fh.file.Close()
					fh.file = nil
				}
				fp, oErr := os.OpenFile(updated.LocalPath, os.O_CREATE|os.O_RDWR, 0o600)
				if oErr != nil {
					fh.mu.Unlock()
					return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
				}
				fh.file = fp
				fh.localPath = updated.LocalPath
			}
			fh.dirty = true
			fh.materialized = true
			fh.node.Entry.Size = newSize
			fh.node.Entry.ModTime = updated.ModTime
			fh.mu.Unlock()
		} else {
			fh.mu.Lock()
			if fh.file != nil {
				if err := fh.file.Truncate(newSize); err != nil {
					fh.mu.Unlock()
					return buildSMB2ErrorResponse(h, statusAccessDenied, h.SessionID, h.TreeID)
				}
			}
			fh.dirty = true
			fh.materialized = true
			fh.node.Entry.Size = newSize
			fh.node.Entry.ModTime = time.Now()
			fh.mu.Unlock()
		}

	case fileRenameInformation: // 10
		if len(inBuf) < 20 {
			return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
		}
		replaceIfExists := inBuf[0] != 0
		nameLen := int(binary.LittleEndian.Uint32(inBuf[16:20]))
		if 20+nameLen > len(inBuf) {
			return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
		}
		targetRaw := decodeUTF16LE(inBuf[20 : 20+nameLen])
		dstPath, valid := smbPathToVFS(targetRaw)
		if !valid || dstPath == "/" {
			return buildSMB2ErrorResponse(h, statusObjectNameInvalid, h.SessionID, h.TreeID)
		}
		if errStatus := c.executeRename(fh, dstPath, replaceIfExists); errStatus != statusSuccess {
			return buildSMB2ErrorResponse(h, errStatus, h.SessionID, h.TreeID)
		}
	}

	var respBody [2]byte
	binary.LittleEndian.PutUint16(respBody[0:2], 2)
	return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody[:])
}

func (c *smbConn) executeRename(fh *smbHandle, dstPath string, replaceIfExists bool) uint32 {
	fh.mu.Lock()
	oldPath := fh.vfsPath
	fh.mu.Unlock()
	if oldPath == dstPath {
		return statusSuccess
	}

	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()

	if !replaceIfExists {
		if _, err := c.srv.fs.Resolve(ctx, dstPath); err == nil {
			return statusObjectNameCollision
		}
	}

	st := c.srv.fs.Staging()
	if st != nil {
		oldParent, oldErr := c.srv.fs.Resolve(ctx, path.Dir(oldPath))
		newParent, newErr := c.srv.fs.Resolve(ctx, path.Dir(dstPath))
		if oldErr == nil && newErr == nil && oldParent.Entry.IsDir && newParent.Entry.IsDir {
			oldName := path.Base(oldPath)
			newName := path.Base(dstPath)
			if se, ok := st.Lookup(oldParent.Entry.ID, oldName); ok && !se.Deleted && se.Materialized {
				if se.State == vfs.StagedClean && se.RemoteID != "" && !strings.HasPrefix(se.RemoteID, "staged:") {
					if err := c.srv.fs.RenameOrMove(ctx, oldPath, dstPath); err != nil {
						return mapVFSError(err)
					}
					renamed, _, _ := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, se.RemoteID)
					st.MarkClean(renamed.ID, renamed.Generation, se.RemoteID, se.RemotePick)
					fh.mu.Lock()
					fh.vfsPath = dstPath
					fh.node.Path = dstPath
					fh.node.ParentCID = newParent.Entry.ID
					fh.node.Entry.Name = newName
					fh.mu.Unlock()
					return statusSuccess
				}
				var dstRemoteID string
				if e, found, lErr := c.srv.fs.API().LookupEntry(ctx, newParent.Entry.ID, newName); lErr == nil && found && !e.IsDir {
					dstRemoteID = e.ID
				}
				oldRemoteID := se.RemoteID
				oldTaskID := se.UploadTaskID
				renamed, replacedTaskID, renOK := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, dstRemoteID)
				if renOK {
					if oldRemoteID != "" && !strings.HasPrefix(oldRemoteID, "staged:") && oldRemoteID != dstRemoteID {
						_ = c.srv.fs.API().Delete(ctx, oldParent.Entry.ID, oldRemoteID)
					}
					if c.srv.uploads != nil {
						c.srv.uploads.CancelByStagedID(renamed.ID)
						if oldTaskID != "" {
							_ = c.srv.uploads.Cancel(oldTaskID)
						}
						if replacedTaskID != "" {
							_ = c.srv.uploads.Cancel(replacedTaskID)
						}
						if renamed.OpenWriters == 0 && renamed.State == vfs.StagedDirty {
							c.srv.uploads.EnqueueStaged(renamed, true)
						}
					}
					fh.mu.Lock()
					fh.vfsPath = dstPath
					fh.node.Path = dstPath
					fh.node.ParentCID = newParent.Entry.ID
					fh.node.Entry.Name = newName
					fh.mu.Unlock()
					return statusSuccess
				}
			}
			// 若远端文件重命名覆盖了一个本地暂存目标，清理暂存并取消其上传。
			if dstStaged, ok := st.Remove(newParent.Entry.ID, newName); ok && c.srv.uploads != nil {
				c.srv.uploads.CancelByStagedID(dstStaged.ID)
			}
		}
	}

	if err := c.srv.fs.RenameOrMove(ctx, oldPath, dstPath); err != nil {
		return mapVFSError(err)
	}
	var newParentCID string
	if np, nErr := c.srv.fs.Resolve(ctx, path.Dir(dstPath)); nErr == nil && np.Entry.IsDir {
		newParentCID = np.Entry.ID
	}
	fh.mu.Lock()
	fh.vfsPath = dstPath
	fh.node.Path = dstPath
	if newParentCID != "" {
		fh.node.ParentCID = newParentCID
	}
	fh.node.Entry.Name = path.Base(dstPath)
	fh.mu.Unlock()
	return statusSuccess
}

func (c *smbConn) handleIoctl(h smb2Header, msg []byte) []byte {
	if len(msg) < smb2HeaderSize+56 {
		return buildSMB2ErrorResponse(h, statusInvalidParameter, h.SessionID, h.TreeID)
	}
	body := msg[smb2HeaderSize:]
	ctlCode := binary.LittleEndian.Uint32(body[4:8])
	fid := readFileID(body[8:24])

	switch ctlCode {
	case fsctlDFSGetReferrals:
		return buildSMB2ErrorResponse(h, statusFsDriverRequired, h.SessionID, h.TreeID)

	case fsctlValidateNegotiateInfo:
		// SMB 3.0 / 3.0.2 客户端要求校验协商参数（SMB 3.1.1 由 Preauth Integrity 替代）
		c.stateMu.RLock()
		dialect := c.dialect
		c.stateMu.RUnlock()

		var out [24]byte
		binary.LittleEndian.PutUint32(out[0:4], capLargeMTU)
		copy(out[4:20], c.srv.serverGUID[:])
		binary.LittleEndian.PutUint16(out[20:22], secModeSigningEnabled|secModeSigningRequired)
		binary.LittleEndian.PutUint16(out[22:24], dialect)

		respBody := make([]byte, 48+len(out))
		binary.LittleEndian.PutUint16(respBody[0:2], 49)
		binary.LittleEndian.PutUint32(respBody[4:8], ctlCode)
		writeFileID(respBody[8:24], fid)
		binary.LittleEndian.PutUint32(respBody[24:28], smb2HeaderSize+48) // InputOffset
		binary.LittleEndian.PutUint32(respBody[32:36], smb2HeaderSize+48) // OutputOffset
		binary.LittleEndian.PutUint32(respBody[36:40], uint32(len(out)))
		copy(respBody[48:], out[:])
		return buildSMB2Response(h, statusSuccess, h.SessionID, h.TreeID, respBody)

	case fsctlQueryNetworkInterfaceInf:
		return buildSMB2ErrorResponse(h, statusNotSupported, h.SessionID, h.TreeID)

	default:
		return buildSMB2ErrorResponse(h, statusNotSupported, h.SessionID, h.TreeID)
	}
}

func mapVFSError(err error) uint32 {
	switch {
	case err == nil:
		return statusSuccess
	case errors.Is(err, vfs.ErrNotFound):
		return statusObjectNameNotFound
	case errors.Is(err, vfs.ErrReadOnly):
		return statusMediaWriteProtected
	case errors.Is(err, vfs.ErrStagingFull):
		return statusDiskFull
	default:
		log.Printf("[smbserver] VFS 操作错误: %v", err)
		return statusAccessDenied
	}
}

// ListenAndServeLoopback 便捷启动器：绑定 127.0.0.1:0 并返回监听端口与 Server 实例。
func ListenAndServeLoopback(fs *vfs.FS, uploads *upload.Queue, cfg Config) (*Server, int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, 0, fmt.Errorf("监听本地 SMB 回环端口失败: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	srv := New(fs, uploads, cfg)
	go func() {
		if err := srv.Serve(ln); err != nil {
			log.Printf("[smbserver] 本地 SMB 服务退出 (port=%d): %v", port, err)
		}
	}()
	return srv, port, nil
}
