package webdav

import (
	"context"
	"crypto/subtle"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/provider"
	"github.com/Acefake/115-mount/internal/upload"
	"github.com/Acefake/115-mount/internal/vfs"
)

// Server 提供 WebDAV 服务，支持只读防误删锁及可选读写（MKCOL/MOVE/DELETE/PUT）。
type Server struct {
	fs          *vfs.FS
	uploads     *upload.Queue
	prefix      string
	mu          sync.RWMutex
	user        string
	pass        string
	ro          bool
	lastLogNano atomic.Int64
}

// New 创建 WebDAV Handler。
func New(fs *vfs.FS, uploads *upload.Queue, prefix, user, pass string, readOnly bool) *Server {
	prefix = "/" + strings.Trim(prefix, "/")
	if prefix == "/" {
		prefix = "/dav"
	}
	return &Server{
		fs:      fs,
		uploads: uploads,
		prefix:  prefix,
		user:    user,
		pass:    pass,
		ro:      readOnly,
	}
}

// SetAuth 更新 WebDAV Basic Auth 凭据。
func (s *Server) SetAuth(user, pass string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.user = user
	s.pass = pass
}

// SetReadOnly 动态切换 WebDAV 只读锁。
func (s *Server) SetReadOnly(ro bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ro = ro
}

// Prefix 返回 WebDAV 挂载前缀。
func (s *Server) Prefix() string {
	return s.prefix
}

func (s *Server) checkAuth(r *http.Request) bool {
	s.mu.RLock()
	user, pass := s.user, s.pass
	s.mu.RUnlock()
	if pass == "" {
		return true
	}
	u, p, ok := r.BasicAuth()
	if !ok {
		return false
	}
	uOK := user == "" || subtle.ConstantTimeCompare([]byte(u), []byte(user)) == 1
	pOK := subtle.ConstantTimeCompare([]byte(p), []byte(pass)) == 1
	return uOK && pOK
}

func (s *Server) isReadOnly() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ro
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		w.Header().Set("WWW-Authenticate", `Basic realm="YM-DRIVE"`)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	ro := s.isReadOnly()
	w.Header().Set("MS-Author-Via", "DAV")
	if ro {
		w.Header().Set("DAV", "1")
		w.Header().Set("Allow", "OPTIONS, PROPFIND, GET, HEAD")
	} else {
		w.Header().Set("DAV", "1, 2")
		w.Header().Set("Allow", "OPTIONS, PROPFIND, PROPPATCH, GET, HEAD, MKCOL, MOVE, DELETE, PUT, LOCK, UNLOCK")
	}

	rel := strings.TrimPrefix(r.URL.Path, s.prefix)
	if rel == "" {
		rel = "/"
	}
	if !strings.HasPrefix(rel, "/") {
		rel = "/" + rel
	}
	rel = vfs.CleanPath(rel)

	switch r.Method {
	case http.MethodOptions:
		w.WriteHeader(http.StatusOK)
	case "PROPFIND":
		s.handlePropfind(w, r, rel)
	case http.MethodGet, http.MethodHead:
		s.handleGet(w, r, rel)
	case "MKCOL":
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handleMkcol(w, r, rel)
	case "MOVE":
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handleMove(w, r, rel)
	case http.MethodDelete:
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handleDelete(w, r, rel)
	case http.MethodPut:
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handlePut(w, r, rel)
	case "LOCK":
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handleLock(w, r)
	case "UNLOCK":
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "PROPPATCH":
		if ro {
			http.Error(w, "YM-DRIVE WebDAV 当前为只读模式", http.StatusMethodNotAllowed)
			return
		}
		s.handleProppatch(w, r, rel)
	default:
		http.Error(w, "不支持的 WebDAV 方法", http.StatusMethodNotAllowed)
	}
}

var lockSeq atomic.Uint64

func (s *Server) handleLock(w http.ResponseWriter, r *http.Request) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 64<<10))
	}
	token := fmt.Sprintf("opaquelocktoken:115mount-%d-%d", time.Now().UnixNano(), lockSeq.Add(1))
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Lock-Token", "<"+token+">")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?>
<D:prop xmlns:D="DAV:">
  <D:lockdiscovery>
    <D:activelock>
      <D:locktype><D:write/></D:locktype>
      <D:lockscope><D:exclusive/></D:lockscope>
      <D:depth>0</D:depth>
      <D:timeout>Second-600</D:timeout>
      <D:locktoken><D:href>%s</D:href></D:locktoken>
    </D:activelock>
  </D:lockdiscovery>
</D:prop>`, token)
}

type proppatchMultistatus struct {
	XMLName   xml.Name            `xml:"D:multistatus"`
	Xmlns     string              `xml:"xmlns:D,attr"`
	Responses []proppatchResponse `xml:"D:response"`
}

type proppatchResponse struct {
	Href     string            `xml:"D:href"`
	Propstat proppatchPropstat `xml:"D:propstat"`
}

type proppatchPropstat struct {
	Prop   struct{} `xml:"D:prop"`
	Status string   `xml:"D:status"`
}

func (s *Server) handleProppatch(w http.ResponseWriter, r *http.Request, rel string) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 64<<10))
	}
	ms := proppatchMultistatus{
		Xmlns: "DAV:",
		Responses: []proppatchResponse{{
			Href: s.prefix + encodeDAVPath(rel),
			Propstat: proppatchPropstat{
				Status: "HTTP/1.1 200 OK",
			},
		}},
	}
	payload, err := xml.MarshalIndent(ms, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func (s *Server) writableFS() *vfs.FS {
	return s.fs.CloneForMount(s.fs.RootCID(), false)
}

func (s *Server) handleMkcol(w http.ResponseWriter, r *http.Request, rel string) {
	if isOSProbePath(rel) {
		http.Error(w, "忽略系统元数据目录", http.StatusForbidden)
		return
	}
	if _, err := s.writableFS().Mkdir(r.Context(), rel); err != nil {
		s.writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleMove(w http.ResponseWriter, r *http.Request, rel string) {
	destHeader := strings.TrimSpace(r.Header.Get("Destination"))
	if destHeader == "" {
		http.Error(w, "缺少 Destination 请求头", http.StatusBadRequest)
		return
	}
	u, err := url.Parse(destHeader)
	if err != nil {
		http.Error(w, "Destination 不合法", http.StatusBadRequest)
		return
	}
	dstRel := strings.TrimPrefix(u.Path, s.prefix)
	if dstRel == "" {
		dstRel = "/"
	}
	dstRel = vfs.CleanPath(dstRel)
	oldProbe := isOSProbePath(rel)
	newProbe := isOSProbePath(dstRel)
	if oldProbe && newProbe {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if oldProbe {
		http.NotFound(w, r)
		return
	}
	if newProbe {
		http.Error(w, "不允许将文件重命名为系统元数据文件名", http.StatusForbidden)
		return
	}
	if st := s.fs.Staging(); st != nil {
		oldParent, oldErr := s.fs.Resolve(r.Context(), path.Dir(rel))
		newParent, newErr := s.fs.Resolve(r.Context(), path.Dir(dstRel))
		if oldErr == nil && newErr == nil && oldParent.Entry.IsDir && newParent.Entry.IsDir {
			oldName := path.Base(rel)
			newName := path.Base(dstRel)
			if se, ok := st.Lookup(oldParent.Entry.ID, oldName); ok && !se.Deleted && se.Materialized {
				if se.State == vfs.StagedClean && se.RemoteID != "" && !strings.HasPrefix(se.RemoteID, "staged:") {
					if err := s.writableFS().RenameOrMove(r.Context(), rel, dstRel); err != nil {
						s.writeErr(w, err)
						return
					}
					renamed, _, _ := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, se.RemoteID)
					st.MarkClean(renamed.ID, renamed.Generation, se.RemoteID, se.RemotePick)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				var dstRemoteID string
				if e, found, lErr := s.fs.API().LookupEntry(r.Context(), newParent.Entry.ID, newName); lErr == nil && found && !e.IsDir {
					dstRemoteID = e.ID
				}
				oldRemoteID := se.RemoteID
				oldTaskID := se.UploadTaskID
				renamed, replacedTaskID, renOK := st.Rename(oldParent.Entry.ID, oldName, newParent.Entry.ID, newName, dstRemoteID)
				if renOK {
					// 若原脏文件之前有远端同名版本且与目标远端不同，删除旧远端避免重命名后旧名复活。
					if oldRemoteID != "" && !strings.HasPrefix(oldRemoteID, "staged:") && oldRemoteID != dstRemoteID {
						_ = s.fs.API().Delete(r.Context(), oldParent.Entry.ID, oldRemoteID)
					}
					if s.uploads != nil {
						s.uploads.CancelByStagedID(renamed.ID)
						if oldTaskID != "" {
							_ = s.uploads.Cancel(oldTaskID)
						}
						if replacedTaskID != "" {
							_ = s.uploads.Cancel(replacedTaskID)
						}
						if renamed.OpenWriters == 0 && renamed.State == vfs.StagedDirty {
							s.uploads.EnqueueStaged(renamed, true)
						}
					}
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
			// 远端文件移动覆盖了一个本地暂存目标：先清理目标暂存并取消其上传。
			if dstStaged, ok := st.Remove(newParent.Entry.ID, newName); ok && s.uploads != nil {
				s.uploads.CancelByStagedID(dstStaged.ID)
			}
		}
	}
	if err := s.writableFS().RenameOrMove(r.Context(), rel, dstRel); err != nil {
		s.writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request, rel string) {
	if isOSProbePath(rel) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if st := s.fs.Staging(); st != nil {
		if targetNode, nErr := s.fs.Resolve(r.Context(), rel); nErr == nil && targetNode.Entry.IsDir {
			for _, child := range st.RemoveByParentCID(targetNode.Entry.ID) {
				if s.uploads != nil {
					s.uploads.CancelByStagedID(child.ID)
				}
			}
		}
		if parent, err := s.fs.Resolve(r.Context(), path.Dir(rel)); err == nil && parent.Entry.IsDir {
			name := path.Base(rel)
			if se, ok := st.Remove(parent.Entry.ID, name); ok {
				if s.uploads != nil {
					s.uploads.CancelByStagedID(se.ID)
				}
				if se.RemoteID == "" || strings.HasPrefix(se.RemoteID, "staged:") {
					if _, remoteExists, lErr := s.fs.API().LookupEntry(r.Context(), parent.Entry.ID, name); lErr == nil && !remoteExists {
						w.WriteHeader(http.StatusNoContent)
						return
					}
				}
			}
		}
	}
	if err := s.writableFS().Delete(r.Context(), rel); err != nil {
		s.writeErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, rel string) {
	if s.uploads == nil {
		http.Error(w, "上传队列未启用", http.StatusMethodNotAllowed)
		return
	}
	if isOSProbePath(rel) {
		if r.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 4<<20))
		}
		w.WriteHeader(http.StatusCreated)
		return
	}
	parent, err := s.fs.Resolve(r.Context(), path.Dir(rel))
	if err != nil || !parent.Entry.IsDir {
		s.writeErr(w, vfs.ErrNotFound)
		return
	}
	fileName := path.Base(rel)

	// 优先写入共享 StagingStore：先落临时文件，完整传输完成后再原子替换，避免断连损坏现有文件。
	if st := s.fs.Staging(); st != nil {
		var remoteID string
		if existing, err := s.fs.Resolve(r.Context(), rel); err == nil {
			if existing.Entry.IsDir {
				http.Error(w, "目标路径是文件夹", http.StatusMethodNotAllowed)
				return
			}
			if !strings.HasPrefix(existing.Entry.ID, "staged:") {
				remoteID = existing.Entry.ID
			}
		}
		tmpFile, err := os.CreateTemp(st.Dir(), ".dav-put-*.tmp")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		tmpPath := tmpFile.Name()
		n, copyErr := io.Copy(tmpFile, r.Body)
		_ = tmpFile.Close()
		if copyErr != nil {
			_ = os.Remove(tmpPath)
			http.Error(w, copyErr.Error(), http.StatusInternalServerError)
			return
		}
		se, replacedTaskID, err := st.ReplaceFromFile(parent.Entry.ID, fileName, remoteID, tmpPath, n)
		if err != nil {
			_ = os.Remove(tmpPath)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if replacedTaskID != "" {
			_ = s.uploads.Cancel(replacedTaskID)
		}
		s.uploads.EnqueueStaged(se, true)
		w.WriteHeader(http.StatusCreated)
		return
	}

	tmpDir := filepath.Join(os.TempDir(), "115-mount-staging")
	_ = os.MkdirAll(tmpDir, 0o700)
	tmpFile, err := os.CreateTemp(tmpDir, "dav-upload-*")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	n, err := io.Copy(tmpFile, r.Body)
	_ = tmpFile.Close()
	if err != nil {
		_ = os.Remove(tmpFile.Name())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.uploads.Enqueue(parent.Entry.ID, fileName, tmpFile.Name(), n)
	w.WriteHeader(http.StatusCreated)
}

type multistatus struct {
	XMLName   xml.Name      `xml:"D:multistatus"`
	Xmlns     string        `xml:"xmlns:D,attr"`
	Responses []davResponse `xml:"D:response"`
}

type davResponse struct {
	Href     string      `xml:"D:href"`
	Propstat davPropstat `xml:"D:propstat"`
}

type davPropstat struct {
	Prop   davProp `xml:"D:prop"`
	Status string  `xml:"D:status"`
}

type davProp struct {
	DisplayName   string          `xml:"D:displayname"`
	ResourceType  davResourceType `xml:"D:resourcetype"`
	ContentLength *int64          `xml:"D:getcontentlength,omitempty"`
	ContentType   string          `xml:"D:getcontenttype,omitempty"`
	LastModified  string          `xml:"D:getlastmodified,omitempty"`
}

type davResourceType struct {
	Collection *struct{} `xml:"D:collection,omitempty"`
}

// isOSProbePath 复用 vfs.IsOSProbePath 统一短路 OS 虚拟探测文件。
func isOSProbePath(rel string) bool {
	return vfs.IsOSProbePath(rel)
}

func (s *Server) handlePropfind(w http.ResponseWriter, r *http.Request, rel string) {
	if isOSProbePath(rel) {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	node, err := s.fs.Resolve(ctx, rel)
	if err != nil {
		s.writeErr(w, err)
		return
	}

	depth := strings.TrimSpace(r.Header.Get("Depth"))
	if depth == "" {
		depth = "1"
	}

	resps := []davResponse{s.entryResponse(node.Path, node.Entry)}
	if node.Entry.IsDir && depth != "0" {
		children, err := s.fs.ListNode(ctx, node)
		if err != nil {
			s.writeErr(w, err)
			return
		}
		for _, child := range children {
			childPath := path.Join(node.Path, child.Name)
			resps = append(resps, s.entryResponse(childPath, child))
		}
	}

	ms := multistatus{
		Xmlns:     "DAV:",
		Responses: resps,
	}
	payload, err := xml.MarshalIndent(ms, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func (s *Server) entryResponse(rel string, entry provider.Entry) davResponse {
	href := s.prefix + encodeDAVPath(rel)
	if entry.IsDir && !strings.HasSuffix(href, "/") {
		href += "/"
	}
	display := entry.Name
	if display == "" {
		display = "115"
	}
	mod := entry.ModTime
	if mod.IsZero() {
		mod = time.Unix(0, 0)
	}
	prop := davProp{
		DisplayName:  display,
		LastModified: mod.UTC().Format(http.TimeFormat),
	}
	if entry.IsDir {
		prop.ResourceType.Collection = &struct{}{}
	} else {
		sz := entry.Size
		prop.ContentLength = &sz
		if ct := mime.TypeByExtension(path.Ext(entry.Name)); ct != "" {
			prop.ContentType = ct
		} else {
			prop.ContentType = "application/octet-stream"
		}
	}
	return davResponse{
		Href: href,
		Propstat: davPropstat{
			Prop:   prop,
			Status: "HTTP/1.1 200 OK",
		},
	}
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, rel string) {
	if isOSProbePath(rel) {
		http.NotFound(w, r)
		return
	}
	ctx := r.Context()
	node, err := s.fs.Resolve(ctx, rel)
	if err != nil {
		s.writeErr(w, err)
		return
	}
	if node.Entry.IsDir {
		http.Error(w, "这是一个文件夹，请使用 PROPFIND 访问", http.StatusMethodNotAllowed)
		return
	}
	entry := node.Entry
	// 对非条件且 Range 合法的非空 GET 请求预检目标起始分片（沉淀至 L1 且不触发顺序预读），
	// 避免远端取链/403 失败时 http.ServeContent 已写出 200/206 却静默返回 0 字节空响应。
	if r.Method == http.MethodGet && entry.Size > 0 &&
		r.Header.Get("If-Modified-Since") == "" && r.Header.Get("If-None-Match") == "" {
		if probeOff, ok := parseRangeProbeOffset(r.Header.Get("Range"), entry.Size); ok {
			if err := s.fs.ProbeAtNode(ctx, node, probeOff); err != nil {
				s.writeErr(w, err)
				return
			}
		}
	}
	if ct := mime.TypeByExtension(path.Ext(entry.Name)); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}

	seeker := &vfsReadSeeker{
		ctx:  ctx,
		fs:   s.fs,
		node: node,
		onErr: func(err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			s.logErrorThrottled("[webdav] 读取文件 %s 失败: %v", rel, err)
		},
	}
	http.ServeContent(w, r, entry.Name, entry.ModTime, seeker)
}

func parseRangeProbeOffset(rangeHdr string, size int64) (int64, bool) {
	if size <= 0 {
		return 0, false
	}
	rangeHdr = strings.TrimSpace(rangeHdr)
	if rangeHdr == "" {
		return 0, true
	}
	if !strings.HasPrefix(rangeHdr, "bytes=") {
		return 0, false
	}
	spec := strings.TrimPrefix(rangeHdr, "bytes=")
	if idx := strings.IndexByte(spec, ','); idx >= 0 {
		spec = spec[:idx]
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, false
	}
	startStr := strings.TrimSpace(spec[:dash])
	endStr := strings.TrimSpace(spec[dash+1:])
	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, false
		}
		if suffix >= size {
			return 0, true
		}
		return size - suffix, true
	}
	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, false
	}
	if endStr != "" {
		end, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || end < start {
			return 0, false
		}
	}
	return start, true
}

func (s *Server) logErrorThrottled(format string, args ...any) {
	now := time.Now().UnixNano()
	prev := s.lastLogNano.Load()
	if now-prev < int64(5*time.Second) {
		return
	}
	if s.lastLogNano.CompareAndSwap(prev, now) {
		log.Printf(format, args...)
	}
}

func (s *Server) writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, vfs.ErrNotFound):
		http.Error(w, "Not Found", http.StatusNotFound)
	case errors.Is(err, vfs.ErrReadOnly):
		http.Error(w, err.Error(), http.StatusMethodNotAllowed)
	case errors.Is(err, pan115.ErrAuthRequired):
		// 不返回 401，避免 Windows MiniRedir/Finder 误以为 WebDAV 凭据错误而反复弹出系统密码框。
		s.logErrorThrottled("[webdav] 115 会话已过期，请打开管理面板重新扫码登录")
		w.Header().Set("Retry-After", "10")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, pan115.ErrRateLimited):
		s.logErrorThrottled("[webdav] 115 限频退避中: %v", err)
		w.Header().Set("Retry-After", "5")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	default:
		s.logErrorThrottled("[webdav] 操作失败: %v", err)
		http.Error(w, fmt.Sprintf("115 操作失败: %v", err), http.StatusBadGateway)
	}
}

func encodeDAVPath(p string) string {
	clean := vfs.CleanPath(p)
	if clean == "/" {
		return "/"
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	for i, seg := range parts {
		parts[i] = url.PathEscape(seg)
	}
	return "/" + strings.Join(parts, "/")
}

type vfsReadSeeker struct {
	ctx    context.Context
	fs     *vfs.FS
	node   vfs.Node
	offset int64
	onErr  func(error)
}

func (v *vfsReadSeeker) Read(p []byte) (int, error) {
	if v.offset >= v.node.Entry.Size {
		return 0, io.EOF
	}
	n, err := v.fs.ReadAtNode(v.ctx, v.node, p, v.offset)
	v.offset += int64(n)
	if err != nil {
		if !errors.Is(err, io.EOF) && v.onErr != nil {
			v.onErr(err)
		}
		return n, err
	}
	if n == 0 && v.offset >= v.node.Entry.Size {
		return 0, io.EOF
	}
	return n, nil
}

func (v *vfsReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = v.offset + offset
	case io.SeekEnd:
		next = v.node.Entry.Size + offset
	default:
		return 0, errors.New("无效的 seek whence")
	}
	if next < 0 {
		return 0, errors.New("seek 位置不能为负数")
	}
	v.offset = next
	return next, nil
}
