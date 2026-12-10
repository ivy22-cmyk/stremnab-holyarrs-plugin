package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveDownloadDir(t *testing.T) {
	granted := filepath.Join(t.TempDir(), "downloads")
	if got := ResolveDownloadDir(granted, "", "", "/data"); got != granted {
		t.Fatalf("granted downloads folder: got %q want %q", got, granted)
	}
	// Extra download_dir argument is ignored so HolyArrs's downloads path is never overridden.
	if got := ResolveDownloadDir(granted, "", "custom-sub", "/data"); got != granted {
		t.Fatalf("expected override to be ignored: got %q want %q", got, granted)
	}
	if got := ResolveDownloadDir("", "", "", "/data"); got != filepath.Join("/data", "downloads") {
		t.Fatalf("fallback data downloads: got %q", got)
	}
}

func TestResolveFolderConfigUsesUnifiedDownloadsStaging(t *testing.T) {
	root := t.TempDir()
	dlDir := filepath.Join(root, "downloads")
	env := map[string]string{
		"HOLYARRS_PLUGIN_FOLDER_DOWNLOADS": dlDir,
	}
	fc := ResolveFolderConfig(func(k string) string { return env[k] }, "", "/data")
	if got := fc.ForJob("movies", "movie"); got != dlDir {
		t.Fatalf("movie job should stage in downloads dir: got %q want %q", got, dlDir)
	}
	if got := fc.ForJob("tv-sonarr", "series"); got != dlDir {
		t.Fatalf("tv job should stage in downloads dir: got %q want %q", got, dlDir)
	}
	if got := fc.ForJob("", ""); got != dlDir {
		t.Fatalf("default job should stage in downloads dir: got %q want %q", got, dlDir)
	}
}

func TestDownloadManagerRedirectAndAtomicRename(t *testing.T) {
	payloadBytes := []byte("fake-matroska-stream-content-0123456789")
	mux := http.NewServeMux()
	mux.HandleFunc("/resolve/item", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/cdn/Movie.2024.1080p.WEB-DL.mkv", http.StatusFound)
	})
	mux.HandleFunc("/cdn/Movie.2024.1080p.WEB-DL.mkv", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/x-matroska")
		w.Header().Set("Content-Disposition", `attachment; filename="Movie.2024.1080p.WEB-DL.mkv"`)
		_, _ = w.Write(payloadBytes)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	dlDir := t.TempDir()
	dataDir := t.TempDir()
	dm, err := NewDownloadManager(FolderConfig{Movies: dlDir}, dataDir, srv.Client())
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(2 * time.Second)

	spBytes, _ := json.Marshal(StreamPayload{
		ID:       "abc",
		URL:      srv.URL + "/resolve/item",
		Filename: "fallback.mkv",
		Title:    "Movie 2024",
		Size:     int64(len(payloadBytes)),
	})
	id, err := dm.Add(context.Background(), AddJob{
		Name:     "Movie 2024",
		Category: "movies",
		File:     spBytes,
	})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}

	var finished DownloadJob
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		job, ok := dm.Get(id)
		if ok && job.State == "finished" {
			finished = job
			break
		}
		if ok && job.State == "failed" {
			t.Fatalf("download failed: %s", job.Detail)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finished.State != "finished" {
		t.Fatalf("timed out waiting for download finish; last state=%q", finished.State)
	}

	expectedPath := filepath.Join(dlDir, "Movie.2024.1080p.WEB-DL.mkv")
	if finished.ContentPath != expectedPath {
		t.Fatalf("ContentPath = %q, want %q", finished.ContentPath, expectedPath)
	}
	if finished.Progress != 1 || len(finished.Files) != 1 || finished.Files[0].Name != "Movie.2024.1080p.WEB-DL.mkv" {
		t.Fatalf("unexpected finished job metadata: %+v", finished)
	}
	if _, err := os.Stat(expectedPath + ".part"); !os.IsNotExist(err) {
		t.Fatalf("expected .part file to be removed after rename")
	}
	gotBytes, err := os.ReadFile(expectedPath)
	if err != nil || string(gotBytes) != string(payloadBytes) {
		t.Fatalf("unexpected downloaded file contents: %v %q", err, string(gotBytes))
	}
}

func TestDownloadManagerShutdownCleansPartFiles(t *testing.T) {
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		<-r.Context().Done()
	}))
	defer srv.Close()

	dlDir := t.TempDir()
	dm, err := NewDownloadManager(FolderConfig{Downloads: dlDir}, t.TempDir(), srv.Client())
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}

	spBytes, _ := json.Marshal(StreamPayload{
		ID:       "slow",
		URL:      srv.URL + "/video.mp4",
		Filename: "Slow.Movie.2024.mp4",
	})
	if _, err := dm.Add(context.Background(), AddJob{Name: "Slow", File: spBytes}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	<-started
	time.Sleep(50 * time.Millisecond)
	dm.Shutdown(2 * time.Second)

	entries, err := os.ReadDir(dlDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".part") {
			t.Fatalf("leftover .part file after Shutdown: %s", e.Name())
		}
	}
}

