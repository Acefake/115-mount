package webdav

import (
	"context"
	"crypto/subtle"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/Acefake/115-mount/internal/pan115"
	"github.com/Acefake/115-mount/internal/vfs"
)

// Server 提供只读 WebDAV 服务，兼容 macOS Finder、Windows、Infuse、PotPlayer、rclone。
type Server struct {
	fs     *vfs.FS
	prefix string
	user   string
	pass   string
}

// New 创建只读 WebDAV Handler。
func New(fs *vfs.FS, prefix, user, pass string) *Server {
	prefix = "/" + strings.Trim(prefix, "/")
	if prefix == "/" {
		prefix = "/dav"
	}
	return &Server{
		fs:     fs,
		prefix: prefix,
		user:   user,
		pass:   pass,
	}
}

// SetAuth 更新 WebDAV Basic Auth 凭据。
func (s *Server) SetAuth(user, pass string) {
	s.user = user
	s.pass = pass
}

// Prefix 返回 WebDAV 挂载前缀。
func (s *Server) Prefix() string {
	return s.prefix
}

func (s *Server) checkAuth(r *http.Request) bool {
	if s.pass == "" {
		return true
	}
	u, p, ok := r.BasicAuth()
	if !ok {
		return false
	}
	uOK := s.user == "" || subtle.ConstantTimeCompare([]byte(u), []byte(s.user)) == 1
	pOK := subtle.ConstantTimeCompare([]byte(p), []byte(s.pass)) == 1
	return uOK && pOK
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.checkAuth(r) {
		w.Header().Set("WWW-Authenticate", `Basic realm="115-mount"`)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	w.Header().Set("DAV", "1, 2")
	w.Header().Set("MS-Author-Via", "DAV")
	w.Header().Set("Allow", "OPTIONS, PROPFIND, GET, HEAD")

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
	default:
		http.Error(w, "115-mount 当前为只读模式", http.StatusMethodNotAllowed)
	}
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
	ContentLength int64           `xml:"D:getcontentlength,omitempty"`
	ContentType   string          `xml:"D:getcontenttype,omitempty"`
	LastModified  string          `xml:"D:getlastmodified,omitempty"`
}

type davResourceType struct {
	Collection *struct{} `xml:"D:collection,omitempty"`
}

func (s *Server) handlePropfind(w http.ResponseWriter, r *http.Request, rel string) {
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
		children, err := s.fs.API().ListDir(ctx, node.Entry.ID)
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

func (s *Server) entryResponse(rel string, entry pan115.Entry) davResponse {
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
		prop.ContentLength = entry.Size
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
	if ct := mime.TypeByExtension(path.Ext(entry.Name)); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.FormatInt(entry.Size, 10))

	seeker := &vfsReadSeeker{
		ctx:   ctx,
		fs:    s.fs,
		entry: entry,
	}
	http.ServeContent(w, r, entry.Name, entry.ModTime, seeker)
}

func (s *Server) writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, vfs.ErrNotFound):
		http.Error(w, "Not Found", http.StatusNotFound)
	case errors.Is(err, pan115.ErrAuthRequired):
		http.Error(w, err.Error(), http.StatusUnauthorized)
	default:
		http.Error(w, fmt.Sprintf("115 读取失败: %v", err), http.StatusBadGateway)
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
	entry  pan115.Entry
	offset int64
}

func (v *vfsReadSeeker) Read(p []byte) (int, error) {
	if v.offset >= v.entry.Size {
		return 0, io.EOF
	}
	n, err := v.fs.ReadAt(v.ctx, v.entry, p, v.offset)
	v.offset += int64(n)
	if err != nil {
		return n, err
	}
	if n == 0 && v.offset >= v.entry.Size {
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
		next = v.entry.Size + offset
	default:
		return 0, errors.New("无效的 seek whence")
	}
	if next < 0 {
		return 0, errors.New("seek 位置不能为负数")
	}
	v.offset = next
	return next, nil
}
