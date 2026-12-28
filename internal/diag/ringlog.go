package diag

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

var secretPattern = regexp.MustCompile(`(?i)(UID|CID|SEID|KID|Authorization|Bearer|pass|token)\s*[:=]\s*[^\s;,&"]+`)

// RingLog 保存最近 N 条已脱敏的运行日志，用于管理页查看与诊断导出。
type RingLog struct {
	mu      sync.Mutex
	max     int
	entries []string
}

// NewRingLog 创建环形日志缓冲区。
func NewRingLog(max int) *RingLog {
	if max <= 0 {
		max = 400
	}
	return &RingLog{max: max}
}

// Write 实现 io.Writer，可直接接入标准 log.SetOutput(io.MultiWriter(os.Stderr, ring))。
func (r *RingLog) Write(p []byte) (int, error) {
	line := strings.TrimSpace(string(p))
	if line == "" {
		return len(p), nil
	}
	safe := secretPattern.ReplaceAllString(line, "$1=***")
	r.mu.Lock()
	r.entries = append(r.entries, fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), safe))
	if len(r.entries) > r.max {
		r.entries = r.entries[len(r.entries)-r.max:]
	}
	r.mu.Unlock()
	return len(p), nil
}

// Entries 返回最近日志副本。
func (r *RingLog) Entries() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.entries))
	copy(out, r.entries)
	return out
}

// ExportText 导出完整脱敏诊断文本。
func (r *RingLog) ExportText() string {
	return strings.Join(r.Entries(), "\n") + "\n"
}
