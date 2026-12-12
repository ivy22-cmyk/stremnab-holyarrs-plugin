package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	pluginVersion         = "stremnab 1.0.0"
	downloadChunkBytes    = 64 << 10 // 64 KiB fixed copy buffer to keep RAM < 20 MiB
	maxConcurrentDownloads = 3
	maxHTTPBytes          = 50 << 30 // 50 GiB safety ceiling
)

var (
	videoExtRe  = regexp.MustCompile(`(?i)\.(mkv|mp4|m4v|avi|mov|webm|ts)$`)
	genericPath = map[string]bool{
		"resolve":  true,
		"download": true,
		"stream":   true,
		"play":     true,
		"get":      true,
		"file":     true,
	}
)

// AddJob matches HolyArrs hooks.AddJob delivered on op="add".
type AddJob struct {
	Name     string `json:"name"`
	Category string `json:"category,omitempty"`
	File     []byte `json:"file,omitempty"`
	Magnet   string `json:"magnet,omitempty"`
	InfoHash string `json:"info_hash,omitempty"`
	Stopped  bool   `json:"stopped,omitempty"`
}

// DownloadFile matches HolyArrs downloads.File.
type DownloadFile struct {
	Name     string  `json:"name"`
	Size     int64   `json:"size"`
	Progress float64 `json:"progress"`
	Priority int     `json:"priority"`
}

// DownloadJob matches HolyArrs downloads.Job.
type DownloadJob struct {
	ID          string         `json:"ID"`
	Name        string         `json:"Name"`
	Category    string         `json:"Category,omitempty"`
	SavePath    string         `json:"SavePath,omitempty"`
	ContentPath string         `json:"ContentPath,omitempty"`
	Size        int64          `json:"Size"`
	Progress    float64        `json:"Progress"`
	Speed       int64          `json:"Speed"`
	ETA         int64          `json:"ETA"`
	State       string         `json:"State"`
	Detail      string         `json:"Detail,omitempty"`
	Files       []DownloadFile `json:"Files,omitempty"`
	AddedAt     int64          `json:"AddedAt"`
	DoneAt      int64          `json:"DoneAt,omitempty"`
}

type jobRecord struct {
	Job       DownloadJob   `json:"job"`
	Payload   StreamPayload `json:"payload"`
	TargetDir string        `json:"target_dir,omitempty"`
	PartPath  string        `json:"part_path,omitempty"`
	Filename  string        `json:"filename,omitempty"`
	BytesDone int64         `json:"bytes_done,omitempty"`
	LastLogAt int64         `json:"-"`
}

// FolderConfig maps media types to HolyArrs-granted read_write directories.
type FolderConfig struct {
	Movies    string
	TV        string
	Music     string
	Downloads string
}

// HasAny reports whether at least one target folder is configured.
func (fc FolderConfig) HasAny() bool {
	return fc.Movies != "" || fc.TV != "" || fc.Music != "" || fc.Downloads != ""
}

// AllDirs returns all unique non-empty directory paths in FolderConfig.
func (fc FolderConfig) AllDirs() []string {
	var out []string
	seen := make(map[string]bool)
	for _, d := range []string{fc.Movies, fc.TV, fc.Music, fc.Downloads} {
		if d == "" || seen[d] {
			continue
		}
		seen[d] = true
		out = append(out, d)
	}
	return out
}

// ForJob returns the staging download folder configured by HolyArrs (always using the
// shared downloads staging folder so HolyArrs's importer moves files to movies/tv properly).
func (fc FolderConfig) ForJob(_, _ string) string {
	for _, dir := range []string{fc.Downloads, fc.Movies, fc.TV, fc.Music} {
		if dir != "" {
			return dir
		}
	}
	return ""
}

// DownloadManager manages direct HTTP/Debrid downloads for HolyArrs's downloader hook.
type DownloadManager struct {
	folders      FolderConfig
	dataDir      string
	jobsFP       string
	httpClient   *http.Client
	sem          chan struct{}
	bridgeURL      string
	bridgeAPIKey   string
	cleanupStaging bool
	stagingMaxAge  time.Duration

	mu       sync.Mutex
	jobs     map[string]*jobRecord
	cancel   map[string]context.CancelFunc
	onChange func()
	wg       sync.WaitGroup
}

// SetCleanupStaging enables or disables automatic removal of finished staging files
// after maxAge (defaults to 10 minutes when <= 0).
func (dm *DownloadManager) SetCleanupStaging(enabled bool, maxAge time.Duration) {
	dm.mu.Lock()
	dm.cleanupStaging = enabled
	if maxAge <= 0 {
		maxAge = 10 * time.Minute
	}
	dm.stagingMaxAge = maxAge
	dm.mu.Unlock()
}

// StartStagingCleaner periodically removes finished staging files after the grace period.
func (dm *DownloadManager) StartStagingCleaner(ctx context.Context) {
	dm.CleanupFinishedStaging(time.Now())
	dm.wg.Add(1)
	go func() {
		defer dm.wg.Done()
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				dm.CleanupFinishedStaging(now)
			}
		}
	}()
}

// CleanupFinishedStaging removes finished files from staging once they are past the grace window.
func (dm *DownloadManager) CleanupFinishedStaging(now time.Time) int {
	dm.mu.Lock()
	enabled := dm.cleanupStaging
	maxAge := dm.stagingMaxAge
	if maxAge <= 0 {
		maxAge = 10 * time.Minute
	}
	if !enabled {
		dm.mu.Unlock()
		return 0
	}

	type candidate struct {
		id   string
		path string
		age  time.Duration
	}
	var toRemove []candidate
	for id, rec := range dm.jobs {
		if rec.Job.State != "finished" || rec.Job.DoneAt <= 0 || rec.Job.ContentPath == "" {
			continue
		}
		age := now.Sub(time.Unix(rec.Job.DoneAt, 0))
		if age < maxAge {
			continue
		}
		if dm.isPathInsideStagingLocked(rec.Job.ContentPath) {
			toRemove = append(toRemove, candidate{id: id, path: rec.Job.ContentPath, age: age})
		}
	}
	dm.mu.Unlock()

	removed := 0
	for _, c := range toRemove {
		if err := os.Remove(c.path); err == nil || errors.Is(err, os.ErrNotExist) {
			if err == nil {
				removed++
				log.Printf("downloader: cleaned up staged file %s (finished %s ago)", filepath.Base(c.path), c.age.Truncate(time.Second))
			}
			dm.mu.Lock()
			if rec, ok := dm.jobs[c.id]; ok && rec.Job.ContentPath == c.path {
				rec.Job.ContentPath = ""
				dm.saveJobsLocked()
			}
			dm.mu.Unlock()
		}
	}
	return removed
}

func (dm *DownloadManager) isPathInsideStagingLocked(p string) bool {
	clean := filepath.Clean(p)
	for _, dir := range dm.folders.AllDirs() {
		base := filepath.Clean(dir)
		if rel, err := filepath.Rel(base, clean); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			return true
		}
	}
	return false
}

// SetBridgeProxy configures the self-hosted Stremnab server as a stream proxy
// so external CDN domains work inside HolyArrs's outbound host sandbox.
func (dm *DownloadManager) SetBridgeProxy(stremnabURL, apiKey string) {
	dm.mu.Lock()
	dm.bridgeURL = strings.TrimRight(strings.TrimSpace(stremnabURL), "/")
	dm.bridgeAPIKey = strings.TrimSpace(apiKey)
	dm.mu.Unlock()
	dm.notifyChange()
}

// SetOnChange registers a callback invoked whenever jobs are added, updated, or removed.
func (dm *DownloadManager) SetOnChange(fn func()) {
	dm.mu.Lock()
	dm.onChange = fn
	dm.mu.Unlock()
}

func (dm *DownloadManager) notifyChange() {
	dm.mu.Lock()
	fn := dm.onChange
	bURL := dm.bridgeURL
	bKey := dm.bridgeAPIKey
	var jobs []DownloadJob
	if bURL != "" {
		jobs = make([]DownloadJob, 0, len(dm.jobs))
		for _, rec := range dm.jobs {
			jobs = append(jobs, cloneJob(rec.Job))
		}
	}
	dm.mu.Unlock()
	if fn != nil {
		fn()
	}
	if bURL != "" && jobs != nil {
		go dm.pushJobsToBridge(bURL, bKey, jobs)
	}
}

func (dm *DownloadManager) pushJobsToBridge(bURL, bKey string, jobs []DownloadJob) {
	raw, err := json.Marshal(jobs)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, bURL+"/sabnzbd/jobs", bytes.NewReader(raw))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if bKey != "" {
		req.Header.Set("X-API-Key", bKey)
	}
	resp, err := dm.httpClient.Do(req)
	if err != nil {
		return
	}
	resp.Body.Close()
}

// Snapshot returns copies of all tracked job records sorted active-first, then newest-first.
func (dm *DownloadManager) Snapshot() []jobRecord {
	dm.mu.Lock()
	out := make([]jobRecord, 0, len(dm.jobs))
	for _, rec := range dm.jobs {
		cp := *rec
		cp.Job = cloneJob(rec.Job)
		out = append(out, cp)
	}
	dm.mu.Unlock()
	sortJobRecords(out)
	return out
}

// NewDownloadManager initializes the download manager and loads persisted job metadata.
func NewDownloadManager(folders FolderConfig, dataDir string, client *http.Client) (*DownloadManager, error) {
	if !folders.HasAny() {
		return nil, errors.New("no download directory configured or granted")
	}
	for _, dir := range folders.AllDirs() {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create download directory %q: %w", dir, err)
		}
	}
	if client == nil {
		client = newStreamingHTTPClient()
	}
	dm := &DownloadManager{
		folders:    folders,
		dataDir:    dataDir,
		httpClient: client,
		sem:        make(chan struct{}, maxConcurrentDownloads),
		jobs:       make(map[string]*jobRecord),
		cancel:     make(map[string]context.CancelFunc),
	}
	if dataDir != "" {
		dm.jobsFP = filepath.Join(dataDir, "jobs.json")
		dm.loadJobs()
	}
	return dm, nil
}

func newStreamingHTTPClient() *http.Client {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   4,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("too many HTTP redirects")
			}
			scheme := strings.ToLower(req.URL.Scheme)
			if scheme != "http" && scheme != "https" {
				return fmt.Errorf("unsupported redirect scheme %q", req.URL.Scheme)
			}
			// Preserve User-Agent and Accept across redirects; Go stdlib strips Authorization/Cookie on host changes.
			if len(via) > 0 {
				if req.Header.Get("User-Agent") == "" && via[0].Header.Get("User-Agent") != "" {
					req.Header.Set("User-Agent", via[0].Header.Get("User-Agent"))
				}
				if req.Header.Get("Accept") == "" && via[0].Header.Get("Accept") != "" {
					req.Header.Set("Accept", via[0].Header.Get("Accept"))
				}
			}
			return nil
		},
	}
}

// ResolveFolderConfig determines the writable staging directory from HolyArrs's
// HOLYARRS_PLUGIN_FOLDER_DOWNLOADS / HOLYARRS_PLUGIN_FOLDERS env vars, falling back
// to <dataDir>/downloads when no folder was granted.
func ResolveFolderConfig(getenv func(string) string, _ string, dataDir string) FolderConfig {
	folderMap := map[string]string{}
	if raw := strings.TrimSpace(getenv("HOLYARRS_PLUGIN_FOLDERS")); raw != "" {
		var m map[string]string
		if json.Unmarshal([]byte(raw), &m) == nil {
			for k, v := range m {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					folderMap[strings.ToLower(k)] = filepath.Clean(trimmed)
				}
			}
		}
	}
	pick := func(envKey, mapKey string) string {
		if v := strings.TrimSpace(getenv(envKey)); v != "" {
			return filepath.Clean(v)
		}
		return folderMap[mapKey]
	}

	dl := pick("HOLYARRS_PLUGIN_FOLDER_DOWNLOADS", "downloads")
	if dl == "" {
		for _, v := range folderMap {
			dl = v
			break
		}
	}
	if dl == "" && dataDir != "" {
		dl = filepath.Join(dataDir, "downloads")
	}
	return FolderConfig{Downloads: dl}
}

// ResolveDownloadDir returns the staging download folder resolved from HolyArrs env vars.
func ResolveDownloadDir(grantedDownloads, foldersJSON, _, dataDir string) string {
	fc := ResolveFolderConfig(func(k string) string {
		switch k {
		case "HOLYARRS_PLUGIN_FOLDER_DOWNLOADS":
			return grantedDownloads
		case "HOLYARRS_PLUGIN_FOLDERS":
			return foldersJSON
		default:
			return ""
		}
	}, "", dataDir)
	return fc.ForJob("", "")
}

// HandleJob executes one HolyArrs downloader hook operation.
func (dm *DownloadManager) HandleJob(ctx context.Context, op string, payload json.RawMessage) (any, error) {
	switch op {
	case "health":
		return map[string]string{"version": pluginVersion}, nil

	case "add":
		var req AddJob
		if err := json.Unmarshal(payload, &req); err != nil {
			return nil, fmt.Errorf("invalid add payload: %w", err)
		}
		id, err := dm.Add(ctx, req)
		if err != nil {
			return nil, err
		}
		return map[string]string{"id": id}, nil

	case "list":
		var arg struct {
			Category string `json:"category"`
		}
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &arg)
		}
		return dm.List(arg.Category), nil

	case "get":
		var arg struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &arg); err != nil || arg.ID == "" {
			return nil, errors.New("missing id")
		}
		job, ok := dm.Get(arg.ID)
		if !ok {
			return nil, errors.New("not found")
		}
		return job, nil

	case "remove":
		var arg struct {
			ID          string `json:"id"`
			DeleteFiles bool   `json:"delete_files"`
		}
		if err := json.Unmarshal(payload, &arg); err != nil || arg.ID == "" {
			return nil, errors.New("missing id")
		}
		if err := dm.Remove(arg.ID, arg.DeleteFiles); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, nil

	case "pause":
		var arg struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &arg); err != nil || arg.ID == "" {
			return nil, errors.New("missing id")
		}
		if err := dm.Pause(arg.ID); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, nil

	case "resume":
		var arg struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &arg); err != nil || arg.ID == "" {
			return nil, errors.New("missing id")
		}
		if err := dm.Resume(ctx, arg.ID); err != nil {
			return nil, err
		}
		return map[string]bool{"ok": true}, nil

	default:
		return nil, fmt.Errorf("unsupported downloader op %q", op)
	}
}

// Add registers a new HTTP/Debrid download and starts downloading in the background.
func (dm *DownloadManager) Add(ctx context.Context, req AddJob) (string, error) {
	sp, err := decodeStreamPayload(req)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(sp.URL)
	if err != nil || u.Host == "" || (strings.ToLower(u.Scheme) != "http" && strings.ToLower(u.Scheme) != "https") {
		return "", errors.New("stream URL must be http or https")
	}

	normID := strings.TrimSpace(sp.ID)
	normURL := strings.TrimSpace(sp.URL)

	dm.mu.Lock()
	for _, existing := range dm.jobs {
		st := existing.Job.State
		if st != "queued" && st != "downloading" && st != "paused" {
			continue
		}
		if (normID != "" && strings.TrimSpace(existing.Payload.ID) == normID) ||
			(normURL != "" && strings.TrimSpace(existing.Payload.URL) == normURL) {
			existingID := existing.Job.ID
			dm.mu.Unlock()
			log.Printf("downloader: deduplicated active job %s for stream id=%q url=%q", existingID, normID, normURL)
			return existingID, nil
		}
	}

	id := newJobID()
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = sp.Title
	}
	if name == "" {
		name = sp.Filename
	}
	if name == "" {
		name = "stremnab-" + id
	}

	state := "queued"
	detail := "queued"
	if req.Stopped {
		state = "paused"
		detail = "paused"
	}

	targetDir := dm.folders.ForJob(req.Category, sp.MediaType)
	if targetDir == "" {
		dm.mu.Unlock()
		return "", errors.New("no writable download directory available")
	}

	rec := &jobRecord{
		Job: DownloadJob{
			ID:       id,
			Name:     name,
			Category: req.Category,
			SavePath: targetDir,
			Size:     sp.Size,
			State:    state,
			Detail:   detail,
			AddedAt:  time.Now().Unix(),
		},
		Payload:   sp,
		TargetDir: targetDir,
	}

	dm.jobs[id] = rec
	dm.saveJobsLocked()
	dm.mu.Unlock()
	dm.notifyChange()
	log.Printf("downloader: queued %s (%s) -> %s", name, formatBytes(sp.Size), targetDir)

	if !req.Stopped {
		dm.startWorker(ctx, id)
	}
	return id, nil
}

func isMagnetOrTorrentRef(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	return strings.HasPrefix(strings.ToLower(s), "magnet:") || isTorrentURL(s)
}

func decodeStreamPayload(req AddJob) (StreamPayload, error) {
	if isMagnetOrTorrentRef(req.Magnet) {
		return StreamPayload{}, errors.New("magnet/torrent links must be handled by a torrent downloader")
	}
	if len(req.File) > 0 {
		var sp StreamPayload
		if err := json.Unmarshal(req.File, &sp); err == nil && strings.TrimSpace(sp.URL) != "" {
			if isMagnetOrTorrentRef(sp.URL) {
				return StreamPayload{}, errors.New("magnet/torrent links must be handled by a torrent downloader")
			}
			return sp, nil
		}
		raw := strings.TrimSpace(string(req.File))
		if isMagnetOrTorrentRef(raw) {
			return StreamPayload{}, errors.New("magnet/torrent links must be handled by a torrent downloader")
		}
		if strings.HasPrefix(strings.ToLower(raw), "http://") || strings.HasPrefix(strings.ToLower(raw), "https://") {
			return StreamPayload{URL: raw, Title: req.Name}, nil
		}
		return StreamPayload{}, errors.New("invalid stream payload in release file")
	}
	if strings.HasPrefix(strings.ToLower(req.Magnet), "http://") || strings.HasPrefix(strings.ToLower(req.Magnet), "https://") {
		return StreamPayload{URL: req.Magnet, Title: req.Name}, nil
	}
	return StreamPayload{}, errors.New("no stream URL supplied")
}

// List returns current jobs, optionally filtered by category.
func (dm *DownloadManager) List(category string) []DownloadJob {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	out := make([]DownloadJob, 0, len(dm.jobs))
	for _, rec := range dm.jobs {
		if category != "" && rec.Job.Category != "" && !strings.EqualFold(rec.Job.Category, category) {
			continue
		}
		out = append(out, cloneJob(rec.Job))
	}
	return out
}

// Get returns a single job by ID.
func (dm *DownloadManager) Get(id string) (DownloadJob, bool) {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	rec, ok := dm.jobs[id]
	if !ok {
		return DownloadJob{}, false
	}
	return cloneJob(rec.Job), true
}

// Pause halts an active download while keeping its .part file if possible.
func (dm *DownloadManager) Pause(id string) error {
	dm.mu.Lock()
	rec, ok := dm.jobs[id]
	if !ok {
		dm.mu.Unlock()
		return errors.New("not found")
	}
	if rec.Job.State == "finished" || rec.Job.State == "failed" {
		dm.mu.Unlock()
		return nil
	}
	cancel := dm.cancel[id]
	rec.Job.State = "paused"
	rec.Job.Detail = "paused"
	rec.Job.Speed = 0
	rec.Job.ETA = 0
	dm.saveJobsLocked()
	dm.mu.Unlock()
	dm.notifyChange()

	if cancel != nil {
		cancel()
	}
	return nil
}

// Resume restarts a paused or failed download.
func (dm *DownloadManager) Resume(ctx context.Context, id string) error {
	dm.mu.Lock()
	rec, ok := dm.jobs[id]
	if !ok {
		dm.mu.Unlock()
		return errors.New("not found")
	}
	if rec.Job.State == "finished" {
		dm.mu.Unlock()
		return nil
	}
	if dm.cancel[id] != nil {
		dm.mu.Unlock()
		return nil
	}
	rec.Job.State = "queued"
	rec.Job.Detail = "queued"
	dm.saveJobsLocked()
	dm.mu.Unlock()
	dm.notifyChange()

	dm.startWorker(ctx, id)
	return nil
}

// Remove cancels a download, cleans up its .part file, and optionally deletes the completed file.
func (dm *DownloadManager) Remove(id string, deleteFiles bool) error {
	dm.mu.Lock()
	rec, ok := dm.jobs[id]
	if !ok {
		dm.mu.Unlock()
		return errors.New("not found")
	}
	cancel := dm.cancel[id]
	partPath := rec.PartPath
	contentPath := rec.Job.ContentPath
	delete(dm.jobs, id)
	delete(dm.cancel, id)
	dm.saveJobsLocked()
	dm.mu.Unlock()
	dm.notifyChange()

	if cancel != nil {
		cancel()
	}
	if partPath != "" {
		_ = os.Remove(partPath)
	}
	if deleteFiles && contentPath != "" && isInsideAnyDir(contentPath, dm.folders.AllDirs()) {
		_ = os.Remove(contentPath)
	}
	return nil
}

// Shutdown cancels active transfers, waits briefly for workers to exit, and removes
// any incomplete .part files before process termination.
func (dm *DownloadManager) Shutdown(wait time.Duration) {
	dm.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(dm.cancel))
	var parts []string
	for id, fn := range dm.cancel {
		if fn != nil {
			cancels = append(cancels, fn)
		}
		if rec := dm.jobs[id]; rec != nil && rec.PartPath != "" && rec.Job.State != "finished" {
			parts = append(parts, rec.PartPath)
		}
	}
	for _, rec := range dm.jobs {
		if rec.PartPath != "" && rec.Job.State != "finished" {
			parts = append(parts, rec.PartPath)
		}
	}
	dm.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}

	done := make(chan struct{})
	go func() {
		dm.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(wait):
	}

	for _, p := range parts {
		_ = os.Remove(p)
	}

	dm.mu.Lock()
	dm.saveJobsLocked()
	dm.mu.Unlock()
}

func (dm *DownloadManager) startWorker(parentCtx context.Context, id string) {
	jobCtx, cancel := context.WithCancel(parentCtx)
	dm.mu.Lock()
	if _, exists := dm.jobs[id]; !exists {
		dm.mu.Unlock()
		cancel()
		return
	}
	if prev := dm.cancel[id]; prev != nil {
		prev()
	}
	dm.cancel[id] = cancel
	dm.wg.Add(1)
	dm.mu.Unlock()

	go func() {
		defer dm.wg.Done()
		defer func() {
			cancel()
			dm.mu.Lock()
			delete(dm.cancel, id)
			dm.mu.Unlock()
		}()
		dm.runDownload(jobCtx, id)
	}()
}

func (dm *DownloadManager) runDownload(ctx context.Context, id string) {
	select {
	case dm.sem <- struct{}{}:
		defer func() { <-dm.sem }()
	case <-ctx.Done():
		return
	}

	dm.mu.Lock()
	rec, ok := dm.jobs[id]
	if !ok || rec.Job.State == "paused" || rec.Job.State == "finished" {
		dm.mu.Unlock()
		return
	}
	payload := rec.Payload
	jobName := rec.Job.Name
	targetDir := rec.TargetDir
	if targetDir == "" {
		targetDir = dm.folders.ForJob(rec.Job.Category, payload.MediaType)
	}
	existingPart := rec.PartPath
	existingFilename := rec.Filename
	rec.TargetDir = targetDir
	rec.Job.SavePath = targetDir
	rec.Job.State = "downloading"
	rec.Job.Detail = "resolving"
	dm.saveJobsLocked()
	dm.mu.Unlock()

	var resumeOffset int64
	if existingPart != "" {
		if st, err := os.Stat(existingPart); err == nil && st.Size() > 0 {
			resumeOffset = st.Size()
		}
	}

	resolvedURL, err := dm.resolveFinalStreamURL(ctx, payload)
	if err != nil {
		dm.handleTransferError(ctx, id, existingPart, err)
		return
	}
	if resolvedURL != "" {
		payload.URL = resolvedURL
	}

	resp, err := dm.openStream(ctx, payload, resumeOffset)
	if err != nil {
		dm.handleTransferError(ctx, id, existingPart, err)
		return
	}
	defer resp.Body.Close()

	// If server ignored Range (200 OK instead of 206 Partial Content), restart from byte 0.
	appendMode := resp.StatusCode == http.StatusPartialContent && resumeOffset > 0
	if !appendMode {
		resumeOffset = 0
	}

	totalSize := resp.ContentLength
	if appendMode && totalSize > 0 {
		totalSize += resumeOffset
	} else if totalSize <= 0 && payload.Size > 0 {
		totalSize = payload.Size
	}
	if totalSize > maxHTTPBytes {
		dm.failJob(id, existingPart, fmt.Errorf("file size %d exceeds limit", totalSize))
		return
	}

	finalName := existingFilename
	if finalName == "" {
		finalName = resolveFinalFilename(resp, payload, jobName, id)
	}
	finalPath := dm.uniqueTargetPath(targetDir, id, finalName)
	finalName = filepath.Base(finalPath)
	partPath := finalPath + ".part"
	if existingPart != "" && existingPart != partPath {
		_ = os.Remove(existingPart)
	}

	flags := os.O_CREATE | os.O_WRONLY
	if appendMode {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(partPath, flags, 0o644)
	if err != nil {
		dm.failJob(id, partPath, fmt.Errorf("open part file: %w", err))
		return
	}

	dm.mu.Lock()
	if cur, exists := dm.jobs[id]; exists {
		cur.PartPath = partPath
		cur.Filename = finalName
		cur.BytesDone = resumeOffset
		cur.LastLogAt = time.Now().Unix()
		if totalSize > 0 {
			cur.Job.Size = totalSize
		}
		cur.Job.Detail = "downloading"
		cur.Job.Files = []DownloadFile{{Name: finalName, Size: totalSize, Progress: 0}}
		dm.saveJobsLocked()
	}
	dm.mu.Unlock()
	dm.notifyChange()
	log.Printf("downloader: started %s (%s) -> %s", finalName, formatBytes(totalSize), finalPath)

	written := resumeOffset
	buf := make([]byte, downloadChunkBytes)
	lastTick := time.Now()
	lastBytes := written
	lastSave := time.Now()
	var ewmaSpeed float64

	for {
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			dm.handleContextCancel(id, partPath)
			return
		}
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				_ = f.Close()
				dm.failJob(id, partPath, fmt.Errorf("write part file: %w", werr))
				return
			}
			written += int64(n)
			if written > maxHTTPBytes {
				_ = f.Close()
				dm.failJob(id, partPath, errors.New("download exceeded maximum allowed size"))
				return
			}

			now := time.Now()
			dt := now.Sub(lastTick).Seconds()
			if dt >= 0.25 {
				inst := float64(written-lastBytes) / dt
				if ewmaSpeed == 0 {
					ewmaSpeed = inst
				} else {
					ewmaSpeed = 0.3*inst + 0.7*ewmaSpeed
				}
				lastTick = now
				lastBytes = written
				dm.updateProgress(id, finalName, written, totalSize, int64(ewmaSpeed), now.Sub(lastSave) >= 5*time.Second)
				if now.Sub(lastSave) >= 5*time.Second {
					lastSave = now
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			_ = f.Close()
			if ctx.Err() != nil {
				dm.handleContextCancel(id, partPath)
				return
			}
			dm.failJob(id, partPath, fmt.Errorf("read stream: %w", readErr))
			return
		}
	}

	if err := f.Sync(); err != nil {
		_ = f.Close()
		dm.failJob(id, partPath, fmt.Errorf("sync part file: %w", err))
		return
	}
	if err := f.Close(); err != nil {
		dm.failJob(id, partPath, fmt.Errorf("close part file: %w", err))
		return
	}
	if totalSize > 0 && resp.ContentLength > 0 && written < totalSize {
		dm.failJob(id, partPath, fmt.Errorf("incomplete download: got %d of %d bytes", written, totalSize))
		return
	}

	if err := os.Rename(partPath, finalPath); err != nil {
		dm.failJob(id, partPath, fmt.Errorf("rename completed file: %w", err))
		return
	}

	dm.mu.Lock()
	if cur, exists := dm.jobs[id]; exists {
		cur.PartPath = ""
		cur.Filename = finalName
		cur.BytesDone = written
		cur.Job.Size = written
		cur.Job.Progress = 1
		cur.Job.Speed = 0
		cur.Job.ETA = 0
		cur.Job.State = "finished"
		cur.Job.Detail = "complete"
		cur.Job.SavePath = targetDir
		cur.Job.ContentPath = finalPath
		cur.Job.DoneAt = time.Now().Unix()
		cur.Job.Files = []DownloadFile{{
			Name:     finalName,
			Size:     written,
			Progress: 1,
		}}
		dm.pruneHistoryLocked(100)
		dm.saveJobsLocked()
	}
	dm.mu.Unlock()
	dm.notifyChange()
	log.Printf("downloader: completed %s (%s)", finalName, formatBytes(written))
}

func (dm *DownloadManager) proxyTargetURL(target string) (string, string, bool) {
	dm.mu.Lock()
	bURL := dm.bridgeURL
	bKey := dm.bridgeAPIKey
	dm.mu.Unlock()
	if bURL == "" || strings.HasPrefix(target, bURL+"/") {
		return target, "", false
	}
	return bURL + "/proxy?url=" + url.QueryEscape(target), bKey, true
}

func validateMediaContentType(ct string) error {
	lower := strings.ToLower(strings.TrimSpace(ct))
	if strings.HasPrefix(lower, "text/html") {
		return errors.New("upstream returned HTML error page instead of media stream")
	}
	if strings.HasPrefix(lower, "application/vnd.apple.mpegurl") || strings.HasPrefix(lower, "application/x-mpegurl") {
		return errors.New("HLS (.m3u8) playlists are not supported for direct download")
	}
	return nil
}

func formatUpstreamHTTPError(resp *http.Response) error {
	snippetBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 200))
	snippet := strings.TrimSpace(string(snippetBytes))
	if snippet != "" && !strings.HasPrefix(strings.ToLower(snippet), "<!doctype") && !strings.HasPrefix(strings.ToLower(snippet), "<html") {
		return fmt.Errorf("upstream returned HTTP %d: %s", resp.StatusCode, snippet)
	}
	return fmt.Errorf("upstream returned HTTP %d", resp.StatusCode)
}

func (dm *DownloadManager) resolveFinalStreamURL(ctx context.Context, payload StreamPayload) (string, error) {
	doProbe := func(targetURL, apiKey, method string, withRange bool) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, method, targetURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "HolyArrs-Stremnab/1.0")
		req.Header.Set("Accept", "*/*")
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		for k, v := range payload.Headers {
			if k != "" && v != "" {
				req.Header.Set(k, v)
			}
		}
		if withRange {
			req.Header.Set("Range", "bytes=0-0")
		}
		return dm.httpClient.Do(req)
	}

	probeURL, apiKey, proxied := dm.proxyTargetURL(payload.URL)
	resp, err := doProbe(probeURL, apiKey, http.MethodHead, false)
	if err != nil {
		return "", err
	}
	if proxied && resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		proxied = false
		probeURL = payload.URL
		apiKey = ""
		resp, err = doProbe(probeURL, apiKey, http.MethodHead, false)
		if err != nil {
			return "", err
		}
	}

	needRangeFallback := resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusMethodNotAllowed ||
		resp.StatusCode == http.StatusNotImplemented ||
		(resp.StatusCode >= 200 && resp.StatusCode <= 299 && strings.TrimSpace(resp.Header.Get("Content-Type")) == "")
	if needRangeFallback {
		resp.Body.Close()
		resp, err = doProbe(probeURL, apiKey, http.MethodGet, true)
		if err != nil {
			return "", err
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", formatUpstreamHTTPError(resp)
	}
	if err := validateMediaContentType(resp.Header.Get("Content-Type")); err != nil {
		return "", err
	}

	finalURL := probeURL
	if !proxied && resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	if finalURL != payload.URL {
		log.Printf("downloader: resolved %s -> %s", payload.URL, finalURL)
	}
	return finalURL, nil
}

func (dm *DownloadManager) openStream(ctx context.Context, payload StreamPayload, offset int64) (*http.Response, error) {
	dm.mu.Lock()
	bURL := dm.bridgeURL
	bKey := dm.bridgeAPIKey
	dm.mu.Unlock()

	buildReq := func(reqOffset int64) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, payload.URL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "HolyArrs-Stremnab/1.0")
		req.Header.Set("Accept", "*/*")
		if bURL != "" && bKey != "" && strings.HasPrefix(payload.URL, bURL+"/") {
			req.Header.Set("X-API-Key", bKey)
		}
		for k, v := range payload.Headers {
			if k != "" && v != "" {
				req.Header.Set(k, v)
			}
		}
		if reqOffset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", reqOffset))
		}
		return req, nil
	}

	req, err := buildReq(offset)
	if err != nil {
		return nil, err
	}
	resp, err := dm.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && offset > 0 {
		resp.Body.Close()
		req2, err := buildReq(0)
		if err != nil {
			return nil, err
		}
		resp, err = dm.httpClient.Do(req2)
		if err != nil {
			return nil, err
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		defer resp.Body.Close()
		return nil, formatUpstreamHTTPError(resp)
	}
	if err := validateMediaContentType(resp.Header.Get("Content-Type")); err != nil {
		resp.Body.Close()
		return nil, err
	}
	return resp, nil
}

func (dm *DownloadManager) updateProgress(id, filename string, written, total, speed int64, persist bool) {
	nowUnix := time.Now().Unix()
	var shouldLog bool
	var eta int64
	var prog float64

	dm.mu.Lock()
	rec, ok := dm.jobs[id]
	if !ok || rec.Job.State == "paused" {
		dm.mu.Unlock()
		return
	}
	if total > 0 {
		prog = float64(written) / float64(total)
		if prog > 0.9999 {
			prog = 0.9999
		}
		if speed > 0 && total > written {
			eta = (total - written) / speed
		}
	}
	rec.BytesDone = written
	rec.Job.Progress = prog
	rec.Job.Speed = speed
	rec.Job.ETA = eta
	if total > 0 {
		rec.Job.Size = total
	} else {
		rec.Job.Size = written
	}
	rec.Job.Files = []DownloadFile{{
		Name:     filename,
		Size:     rec.Job.Size,
		Progress: prog,
	}}
	if nowUnix-rec.LastLogAt >= 30 {
		rec.LastLogAt = nowUnix
		shouldLog = true
	}
	if persist {
		dm.saveJobsLocked()
	}
	fn := dm.onChange
	dm.mu.Unlock()

	if shouldLog {
		if total > 0 {
			log.Printf("downloader: %s %.1f%% (%s / %s) at %s/s ETA %s", filename, prog*100, formatBytes(written), formatBytes(total), formatBytes(speed), formatDuration(eta))
		} else {
			log.Printf("downloader: %s %s at %s/s", filename, formatBytes(written), formatBytes(speed))
		}
	}
	if persist {
		dm.notifyChange()
	} else if fn != nil {
		fn()
	}
}

func (dm *DownloadManager) handleTransferError(ctx context.Context, id, partPath string, err error) {
	if ctx.Err() != nil {
		dm.handleContextCancel(id, partPath)
		return
	}
	dm.failJob(id, partPath, err)
}

func (dm *DownloadManager) handleContextCancel(id, partPath string) {
	dm.mu.Lock()
	rec, exists := dm.jobs[id]
	paused := exists && rec.Job.State == "paused"
	if exists && !paused && partPath != "" {
		rec.PartPath = ""
		dm.saveJobsLocked()
	}
	dm.mu.Unlock()

	if !paused && partPath != "" {
		_ = os.Remove(partPath)
	}
}

func (dm *DownloadManager) failJob(id, partPath string, err error) {
	if partPath != "" {
		_ = os.Remove(partPath)
	}
	dm.mu.Lock()
	if rec, ok := dm.jobs[id]; ok {
		rec.PartPath = ""
		rec.Job.State = "failed"
		rec.Job.Detail = err.Error()
		rec.Job.Speed = 0
		rec.Job.ETA = 0
		dm.saveJobsLocked()
	}
	dm.mu.Unlock()
	dm.notifyChange()
	log.Printf("downloader: job %s failed: %v", id, err)
}

func (dm *DownloadManager) pruneHistoryLocked(maxHistory int) {
	if maxHistory <= 0 {
		return
	}
	var history []jobRecord
	for _, rec := range dm.jobs {
		if rec.Job.State == "finished" || rec.Job.State == "failed" {
			history = append(history, *rec)
		}
	}
	if len(history) <= maxHistory {
		return
	}
	sortJobRecords(history)
	for _, old := range history[maxHistory:] {
		delete(dm.jobs, old.Job.ID)
	}
}

func (dm *DownloadManager) uniqueTargetPath(targetDir, jobID, filename string) string {
	base := filepath.Join(targetDir, filename)
	if _, err := os.Stat(base); errors.Is(err, os.ErrNotExist) {
		return base
	}
	// Avoid clobbering another finished file with the same name.
	ext := filepath.Ext(filename)
	stem := strings.TrimSuffix(filename, ext)
	suffix := jobID
	if len(suffix) > 8 {
		suffix = suffix[:8]
	}
	return filepath.Join(targetDir, fmt.Sprintf("%s-%s%s", stem, suffix, ext))
}

var sitePrefixRe = regexp.MustCompile(`(?i)^(?:\([^)]+\)|[a-z0-9-]+\.(?:foo|ag|ms|cc|pw|lol|fun|org|net|com|in|io|me|tv|ws|to|xyz|site|club|vip|live|pro|ink|art|top|icu|one|mov))[._-]+`)

func stripReleaseSitePrefix(fn string) string {
	cleaned := strings.TrimSpace(fn)
	for i := 0; i < 2; i++ {
		next := sitePrefixRe.ReplaceAllString(cleaned, "")
		if next == cleaned || next == "" {
			break
		}
		cleaned = next
	}
	return cleaned
}

// resolveFinalFilename extracts a safe media filename from Content-Disposition,
// the final redirected URL path, or the stream's hint/title metadata.
func resolveFinalFilename(resp *http.Response, payload StreamPayload, fallbackName, jobID string) string {
	if resp != nil {
		if cd := resp.Header.Get("Content-Disposition"); cd != "" {
			if _, params, err := mime.ParseMediaType(cd); err == nil {
				if fn := sanitizeFilename(stripReleaseSitePrefix(params["filename"])); fn != "" {
					return ensureMediaExt(fn, resp.Header.Get("Content-Type"))
				}
			}
		}
		if resp.Request != nil && resp.Request.URL != nil {
			rawBase := path.Base(resp.Request.URL.Path)
			if unescaped, err := url.PathUnescape(rawBase); err == nil {
				rawBase = unescaped
			}
			if fn := sanitizeFilename(stripReleaseSitePrefix(rawBase)); fn != "" && !genericPath[strings.ToLower(fn)] {
				if videoExtRe.MatchString(fn) || strings.Contains(fn, ".") {
					return ensureMediaExt(fn, resp.Header.Get("Content-Type"))
				}
			}
		}
	}

	for _, candidate := range []string{payload.Filename, payload.Title, fallbackName} {
		if fn := sanitizeFilename(candidate); fn != "" {
			ct := ""
			if resp != nil {
				ct = resp.Header.Get("Content-Type")
			}
			return ensureMediaExt(fn, ct)
		}
	}

	return ensureMediaExt("stremnab-"+jobID, "")
}

func sanitizeFilename(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, `\`, "/")
	s = path.Base(s)
	s = strings.Map(func(r rune) rune {
		switch {
		case r < 0x20 || r == 0x7f:
			return -1
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' || r == '"' || r == '<' || r == '>' || r == '|':
			return '_'
		default:
			return r
		}
	}, s)
	s = strings.Trim(s, ". ")
	if s == "" || s == "." || s == ".." {
		return ""
	}
	if len(s) > 200 {
		ext := filepath.Ext(s)
		if len(ext) > 16 {
			ext = ""
		}
		s = strings.TrimSpace(s[:200-len(ext)]) + ext
	}
	return s
}

func ensureMediaExt(name, contentType string) string {
	if videoExtRe.MatchString(name) {
		return name
	}
	ct := strings.ToLower(contentType)
	if strings.Contains(ct, "video/mp4") {
		return name + ".mp4"
	}
	return name + ".mkv"
}

func isInsideAnyDir(target string, dirs []string) bool {
	cleanTarget := filepath.Clean(target)
	for _, dir := range dirs {
		cleanDir := filepath.Clean(dir)
		rel, err := filepath.Rel(cleanDir, cleanTarget)
		if err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}

func cloneJob(j DownloadJob) DownloadJob {
	if len(j.Files) > 0 {
		files := make([]DownloadFile, len(j.Files))
		copy(files, j.Files)
		j.Files = files
	}
	return j
}

func newJobID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("job-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func (dm *DownloadManager) loadJobs() {
	if dm.jobsFP == "" {
		return
	}
	b, err := os.ReadFile(dm.jobsFP)
	if err != nil {
		return
	}
	var recs []*jobRecord
	if err := json.Unmarshal(b, &recs); err != nil {
		return
	}
	for _, r := range recs {
		if r == nil || r.Job.ID == "" {
			continue
		}
		// Any transfer that was mid-flight when the previous process died had its .part
		// removed on shutdown or may be incomplete; mark queued/downloading as failed so
		// HolyArrs can retry cleanly or resume if paused.
		if r.Job.State == "downloading" || r.Job.State == "queued" {
			if r.PartPath != "" {
				_ = os.Remove(r.PartPath)
				r.PartPath = ""
			}
			r.Job.State = "failed"
			r.Job.Detail = "interrupted by plugin restart"
			r.Job.Speed = 0
			r.Job.ETA = 0
		}
		dm.jobs[r.Job.ID] = r
	}
}

func (dm *DownloadManager) saveJobsLocked() {
	if dm.jobsFP == "" {
		return
	}
	recs := make([]*jobRecord, 0, len(dm.jobs))
	for _, r := range dm.jobs {
		recs = append(recs, r)
	}
	raw, err := json.Marshal(recs)
	if err != nil {
		return
	}
	tmp := dm.jobsFP + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, dm.jobsFP)
}

