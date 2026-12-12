package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	ipcPollTimeout   = 45 * time.Second
	ipcAnswerTimeout = 15 * time.Second
	maxIPCJobWorkers = 8
)

// HookJob matches HolyArrs hooks.Job returned by GET /api/v1/plugin-hooks/<hook>.
type HookJob struct {
	ID      string          `json:"id"`
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// HookAnswer matches HolyArrs hooks.Answer posted to POST /api/v1/plugin-hooks/<hook>.
type HookAnswer struct {
	Job   string          `json:"job"`
	Error string          `json:"error,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// FeedCall matches HolyArrs hooks.FeedCall for the releases hook.
type FeedCall struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	Query  string `json:"query,omitempty"`
}

// FeedAnswer matches HolyArrs hooks.FeedAnswer for the releases hook.
type FeedAnswer struct {
	Status int    `json:"status"`
	Type   string `json:"type,omitempty"`
	Body   []byte `json:"body,omitempty"`
}

// PluginSettings captures all environment-injected HolyArrs plugin settings and paths.
type PluginSettings struct {
	DataDir        string
	TargetURL      string
	Token          string
	Folders        FolderConfig
	StremnabURL    string
	StremnabAPIKey string
	EnableHTTP            bool
	EnableTorrents        bool
	CleanupStaging        bool
	CleanupStagingMinutes int
}

func loadSettings() PluginSettings {
	dataDir := strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_DATA"))
	folders := ResolveFolderConfig(
		os.Getenv,
		"",
		dataDir,
	)
	return PluginSettings{
		DataDir:        dataDir,
		TargetURL:      strings.TrimRight(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TARGET")), "/"),
		Token:          strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TOKEN")),
		Folders:        folders,
		StremnabURL:    NormalizeServerURL(os.Getenv("HOLYARRS_PLUGIN_SETTING_STREMNAB_URL")),
		StremnabAPIKey: strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_STREMNAB_API_KEY")),
		EnableHTTP:            parseToggleEnv("HOLYARRS_PLUGIN_SETTING_ENABLE_HTTP", true),
		EnableTorrents:        parseToggleEnv("HOLYARRS_PLUGIN_SETTING_ENABLE_TORRENTS", true),
		CleanupStaging:        parseToggleEnv("HOLYARRS_PLUGIN_SETTING_CLEANUP_IMPORTED_STAGING", true),
		CleanupStagingMinutes: parseMinutesEnv("HOLYARRS_PLUGIN_SETTING_CLEANUP_STAGING_MINUTES", 10),
	}
}

func parseMinutesEnv(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 5 {
		return fallback
	}
	// Snap to steps of 5 minutes (minimum 5).
	return ((n + 2) / 5) * 5
}

func parseToggleEnv(key string, fallback bool) bool {
	val := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch val {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off":
		return false
	default:
		return fallback
	}
}

// IPCClient communicates with HolyArrs's local plugin-hooks API using Bearer auth.
type IPCClient struct {
	baseURL string
	token   string
	http    *http.Client
}

// NewIPCClient creates an HTTP client for HolyArrs's local API target.
func NewIPCClient(baseURL, token string) *IPCClient {
	transport := &http.Transport{
		Proxy: nil, // HOLYARRS_PLUGIN_TARGET is HolyArrs itself; bypass outbound host proxy.
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		IdleConnTimeout: 60 * time.Second,
	}
	return &IPCClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		token:   token,
		http: &http.Client{
			Timeout:   ipcPollTimeout,
			Transport: transport,
		},
	}
}

var errUnauthorized = errors.New("plugin token unauthorized or scope not granted")

func (c *IPCClient) poll(ctx context.Context, hook string) (*HookJob, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/plugin-hooks/"+hook, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil, nil
	case http.StatusOK:
		var job HookJob
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&job); err != nil {
			return nil, fmt.Errorf("decode %s job: %w", hook, err)
		}
		return &job, nil
	case http.StatusUnauthorized, http.StatusForbidden:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, fmt.Errorf("%w (%d)", errUnauthorized, resp.StatusCode)
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("poll %s HTTP %d: %s", hook, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
}

func (c *IPCClient) answer(ctx context.Context, hook string, ans HookAnswer) error {
	raw, err := json.Marshal(ans)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, ipcAnswerTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/api/v1/plugin-hooks/"+hook, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("answer %s HTTP %d: %s", hook, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func (c *IPCClient) putHook(ctx context.Context, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, ipcAnswerTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, c.baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK, http.StatusNoContent:
		return nil
	case http.StatusUnauthorized, http.StatusForbidden:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("%w (%d: %s)", errUnauthorized, resp.StatusCode, strings.TrimSpace(string(msg)))
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("PUT %s HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
}

func (c *IPCClient) publishHomeWidget(ctx context.Context, card HomeCard) error {
	return c.putHook(ctx, "/api/v1/plugin-hooks/home-widget", card)
}

func runHookLoop(ctx context.Context, ipc *IPCClient, hook string, handle func(context.Context, HookJob) (any, error)) {
	sem := make(chan struct{}, maxIPCJobWorkers)
	var wg sync.WaitGroup
	defer wg.Wait()

	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		job, err := ipc.poll(ctx, hook)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("hook %s poll error: %v", hook, err)
			if errors.Is(err, errUnauthorized) {
				backoff = 10 * time.Second
			}
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		backoff = time.Second
		if job == nil {
			continue
		}

		// Handle each job asynchronously so long-polling resumes immediately
		// within HolyArrs's 90-second liveness window.
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		wg.Add(1)
		go func(j HookJob) {
			defer wg.Done()
			defer func() { <-sem }()

			data, herr := handle(ctx, j)
			ans := HookAnswer{Job: j.ID}
			if herr != nil {
				ans.Error = herr.Error()
			} else {
				raw, merr := json.Marshal(data)
				if merr != nil {
					ans.Error = merr.Error()
				} else {
					ans.Data = raw
				}
			}
			if aerr := ipc.answer(ctx, hook, ans); aerr != nil && ctx.Err() == nil {
				log.Printf("hook %s answer error (job %s): %v", hook, j.ID, aerr)
			}
		}(*job)
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("stremnab: ")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	cfg := loadSettings()
	log.Printf("started: stremnab_url=%q http=%v torrents=%v downloads=%q",
		cfg.StremnabURL, cfg.EnableHTTP, cfg.EnableTorrents, cfg.Folders.Downloads)

	bridgeHTTP := &http.Client{
		Timeout: bridgeRequestTimeout,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout: 10 * time.Second,
			IdleConnTimeout:     60 * time.Second,
		},
	}

	resolver := NewStremnabBridge(BridgeConfig{
		StremnabURL:    cfg.StremnabURL,
		StremnabAPIKey: cfg.StremnabAPIKey,
		EnableHTTP:     cfg.EnableHTTP,
		EnableTorrents: cfg.EnableTorrents,
		DataDir:        cfg.DataDir,
	}, bridgeHTTP)

	var dm *DownloadManager
	if cfg.EnableHTTP {
		if !cfg.Folders.HasAny() {
			log.Printf("warning: no granted downloads folder configured; HTTP downloads disabled")
		} else {
			var err error
			dm, err = NewDownloadManager(cfg.Folders, cfg.DataDir, nil)
			if err != nil {
				log.Printf("warning: failed to initialize downloader: %v", err)
			} else {
				if cfg.StremnabURL != "" {
					dm.SetBridgeProxy(cfg.StremnabURL, cfg.StremnabAPIKey)
				}
				dm.SetCleanupStaging(cfg.CleanupStaging, time.Duration(cfg.CleanupStagingMinutes)*time.Minute)
				dm.StartStagingCleaner(ctx)
			}
		}
	}

	if cfg.TargetURL == "" || cfg.Token == "" {
		log.Printf("HOLYARRS_PLUGIN_TARGET or HOLYARRS_PLUGIN_TOKEN not set; idling until signal")
		<-ctx.Done()
		if dm != nil {
			dm.Shutdown(3500 * time.Millisecond)
		}
		log.Printf("stopped")
		return
	}

	ipc := NewIPCClient(cfg.TargetURL, cfg.Token)
	notifyCh := make(chan struct{}, 1)
	triggerWidget := func() {
		select {
		case notifyCh <- struct{}{}:
		default:
		}
	}
	if dm != nil {
		dm.SetOnChange(triggerWidget)
	}

	var loops sync.WaitGroup

	loops.Add(1)
	go func() {
		defer loops.Done()
		runHookLoop(ctx, ipc, "releases", func(jobCtx context.Context, job HookJob) (any, error) {
			var call FeedCall
			if err := json.Unmarshal(job.Payload, &call); err != nil {
				return nil, fmt.Errorf("invalid release call: %w", err)
			}
			return resolver.HandleFeedCall(jobCtx, call), nil
		})
	}()

	loops.Add(1)
	go func() {
		defer loops.Done()
		runHookLoop(ctx, ipc, "downloader", func(jobCtx context.Context, job HookJob) (any, error) {
			if dm == nil {
				if job.Op == "health" {
					return map[string]string{"version": pluginVersion}, nil
				}
				return nil, errors.New("HTTP downloader is disabled or no downloads folder is granted")
			}
			return dm.HandleJob(jobCtx, job.Op, job.Payload)
		})
	}()

	loops.Add(1)
	go func() {
		defer loops.Done()
		runHomeWidgetLoop(ctx, ipc, dm, notifyCh)
	}()

	<-ctx.Done()
	log.Printf("shutting down...")
	if dm != nil {
		dm.Shutdown(3500 * time.Millisecond)
	}
	loops.Wait()
	log.Printf("stopped")
}

func runHomeWidgetLoop(ctx context.Context, ipc *IPCClient, dm *DownloadManager, notifyCh <-chan struct{}) {
	const minUpdateGap = 2 * time.Second
	var unauthLogged bool
	lastSent := time.Time{}

	publish := func() bool {
		err := ipc.publishHomeWidget(ctx, BuildHomeCard(dm))
		if err == nil {
			unauthLogged = false
			lastSent = time.Now()
			return true
		}
		if errors.Is(err, errUnauthorized) {
			if !unauthLogged {
				log.Printf("home-widget hook not permitted yet (%v)", err)
				unauthLogged = true
			}
		} else if ctx.Err() == nil {
			log.Printf("publish home-widget error: %v", err)
		}
		return false
	}

	publish()
	for {
		select {
		case <-ctx.Done():
			return
		case <-notifyCh:
			if wait := minUpdateGap - time.Since(lastSent); wait > 0 {
				if !sleepCtx(ctx, wait) {
					return
				}
				// Drain coalesced notifications accumulated during the throttle window.
				select {
				case <-notifyCh:
				default:
				}
			}
			publish()
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

