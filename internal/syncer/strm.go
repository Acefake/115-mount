package syncer

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Acefake/115-mount/internal/config"
	"github.com/Acefake/115-mount/internal/provider"
)

var videoExts = map[string]bool{
	".mkv": true, ".mp4": true, ".avi": true, ".mov": true,
	".ts": true, ".m2ts": true, ".iso": true, ".webm": true,
	".flv": true, ".rmvb": true, ".wmv": true, ".mpg": true,
	".mpeg": true, ".m4v": true, ".3gp": true,
}

// StrmReport 记录单次 STRM 同步统计。
type StrmReport struct {
	TaskID     string    `json:"task_id"`
	Name       string    `json:"name"`
	Created    int       `json:"created"`
	Updated    int       `json:"updated"`
	Skipped    int       `json:"skipped"`
	Removed    int       `json:"removed"`
	DurationMS int64     `json:"duration_ms"`
	Error      string    `json:"error,omitempty"`
	At         time.Time `json:"at"`
}

// StrmGenerator 将指定 115 目录递归镜像为本地 .strm 文件树（零带宽扫库）。
type StrmGenerator struct {
	api         provider.Provider
	defaultBase func() string
	mu          sync.Mutex
	reports     map[string]StrmReport
}

// NewStrmGenerator 创建 STRM 生成器。
func NewStrmGenerator(api provider.Provider, defaultBase func() string) *StrmGenerator {
	return &StrmGenerator{
		api:         api,
		defaultBase: defaultBase,
		reports:     make(map[string]StrmReport),
	}
}

// Reports 返回所有 STRM 任务最近一次同步报告。
func (g *StrmGenerator) Reports() []StrmReport {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]StrmReport, 0, len(g.reports))
	for _, r := range g.reports {
		out = append(out, r)
	}
	return out
}

// Sync 立即执行一次 STRM 目录同步。
func (g *StrmGenerator) Sync(ctx context.Context, task config.StrmConfig) (StrmReport, error) {
	start := time.Now()
	report := StrmReport{TaskID: task.ID, Name: task.Name, At: start}
	if strings.TrimSpace(task.OutputDir) == "" {
		err := errors.New("STRM 输出目录不能为空")
		report.Error = err.Error()
		g.saveReport(report)
		return report, err
	}
	if err := os.MkdirAll(task.OutputDir, 0o755); err != nil {
		report.Error = err.Error()
		g.saveReport(report)
		return report, err
	}

	baseURL := strings.TrimRight(strings.TrimSpace(task.BaseURL), "/")
	if baseURL == "" && g.defaultBase != nil {
		baseURL = strings.TrimRight(g.defaultBase(), "/")
	}

	seen := make(map[string]bool)
	ctx = provider.WithPriority(ctx, provider.PriorityLow)
	if err := g.walkAndWrite(ctx, task.RootCID, "", task.OutputDir, baseURL, seen, &report); err != nil {
		report.Error = err.Error()
		report.DurationMS = time.Since(start).Milliseconds()
		g.saveReport(report)
		return report, err
	}

	if task.CleanOrph {
		_ = filepath.WalkDir(task.OutputDir, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if strings.EqualFold(filepath.Ext(d.Name()), ".strm") && !seen[p] {
				if os.Remove(p) == nil {
					report.Removed++
				}
			}
			return nil
		})
	}

	report.DurationMS = time.Since(start).Milliseconds()
	g.saveReport(report)
	return report, nil
}

func (g *StrmGenerator) walkAndWrite(
	ctx context.Context,
	cid string,
	relDir string,
	outRoot string,
	baseURL string,
	seen map[string]bool,
	report *StrmReport,
) error {
	entries, err := g.api.ListDir(ctx, cid)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e.IsDir {
			nextRel := filepath.Join(relDir, sanitizeLocalName(e.Name))
			if err := g.walkAndWrite(ctx, e.ID, nextRel, outRoot, baseURL, seen, report); err != nil {
				return err
			}
			continue
		}
		ext := strings.ToLower(path.Ext(e.Name))
		if !videoExts[ext] || e.PickCode == "" {
			continue
		}

		stem := strings.TrimSuffix(sanitizeLocalName(e.Name), filepath.Ext(e.Name))
		targetDir := filepath.Join(outRoot, relDir)
		targetFile := filepath.Join(targetDir, stem+".strm")
		seen[targetFile] = true

		streamURL := fmt.Sprintf("%s/stream/%s/%s\n", baseURL, url.PathEscape(e.PickCode), url.PathEscape(e.Name))
		if existing, err := os.ReadFile(targetFile); err == nil {
			if string(existing) == streamURL {
				report.Skipped++
				continue
			}
			if err := os.WriteFile(targetFile, []byte(streamURL), 0o644); err != nil {
				return err
			}
			report.Updated++
			continue
		}
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(targetFile, []byte(streamURL), 0o644); err != nil {
			return err
		}
		report.Created++
	}
	return nil
}

func (g *StrmGenerator) saveReport(r StrmReport) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.reports[r.TaskID] = r
}

func sanitizeLocalName(name string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "：", "*", "_", "?", "_", "\"", "_", "<", "_", ">", "_", "|", "_")
	return strings.TrimSpace(r.Replace(name))
}
