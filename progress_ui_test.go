package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestManifestPlainTextFieldsNoAngleBrackets(t *testing.T) {
	raw, err := os.ReadFile("holyarrs-plugin.json")
	if err != nil {
		t.Fatalf("read holyarrs-plugin.json: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		t.Fatalf("parse raw holyarrs-plugin.json: %v", err)
	}
	for _, forbidden := range []string{"sha256", "platforms", "size", "icon"} {
		if _, exists := rawMap[forbidden]; exists {
			t.Fatalf("manifest must omit publish-injected field %q", forbidden)
		}
	}

	var m struct {
		ID              string   `json:"id"`
		Name            string   `json:"name"`
		Version         string   `json:"version"`
		Author          string   `json:"author"`
		Description     string   `json:"description"`
		LongDescription string   `json:"long_description"`
		HowItWorks      []string `json:"how_it_works"`
		WhatsNew        string   `json:"whats_new"`
		Category        string   `json:"category"`
		Repo            string   `json:"repo"`
		SupportEmail    string   `json:"support_email"`
		SupportURL      string   `json:"support_url"`
		IconFile        string   `json:"icon_file"`
		Access          struct {
			Hosts   []string `json:"hosts"`
			Actions []string `json:"actions"`
			Folders []struct {
				Name string `json:"name"`
				Why  string `json:"why"`
			} `json:"folders"`
		} `json:"access"`
		Settings []struct {
			Key     string `json:"key"`
			Label   string `json:"label"`
			Type    string `json:"type"`
			Default any    `json:"default"`
			Help    string `json:"help"`
		} `json:"settings"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("parse holyarrs-plugin.json: %v", err)
	}
	check := func(field, s string, maxLen int) {
		t.Helper()
		if strings.ContainsAny(s, "<>") {
			t.Fatalf("manifest field %s contains forbidden markup characters (< or >): %q", field, s)
		}
		if maxLen > 0 && len(s) > maxLen {
			t.Fatalf("manifest field %s length %d exceeds publish limit %d", field, len(s), maxLen)
		}
	}
	check("name", m.Name, 40)
	check("author", m.Author, 40)
	check("description", m.Description, 160)
	check("long_description", m.LongDescription, 2000)
	check("whats_new", m.WhatsNew, 300)
	check("category", m.Category, 24)
	if len(m.HowItWorks) == 0 || len(m.HowItWorks) > 8 {
		t.Fatalf("how_it_works count %d must be 1..8", len(m.HowItWorks))
	}
	for i, s := range m.HowItWorks {
		check("how_it_works", s, 160)
		_ = i
	}
	if !strings.HasPrefix(m.Repo, "https://") || !strings.HasPrefix(m.SupportURL, "https://") {
		t.Fatalf("repo (%q) and support_url (%q) must use https://", m.Repo, m.SupportURL)
	}
	if strings.TrimSpace(m.SupportEmail) == "" {
		t.Fatalf("support_email is required")
	}
	info, err := os.Stat(m.IconFile)
	if err != nil {
		t.Fatalf("stat icon_file %q: %v", m.IconFile, err)
	}
	if info.Size() <= 0 || info.Size() > 48<<10 {
		t.Fatalf("icon_file %q size %d invalid", m.IconFile, info.Size())
	}
	for _, h := range m.Access.Hosts {
		if strings.Contains(h, "*") {
			t.Fatalf("manifest access.hosts must not contain wildcards: %q", h)
		}
	}
	for _, f := range m.Access.Folders {
		check("folder.why("+f.Name+")", f.Why, 160)
	}
	for _, st := range m.Settings {
		check("setting.label("+st.Key+")", st.Label, 48)
		check("setting.help("+st.Key+")", st.Help, 160)
		if st.Type == "secret" && st.Default != nil && st.Default != "" {
			t.Fatalf("secret setting %q must not have a default", st.Key)
		}
	}
}

func TestBuildHomeCardNilAndIdle(t *testing.T) {
	nilCard := BuildHomeCard(nil)
	if nilCard.Title == "" || len(nilCard.Rows) != 1 || nilCard.Rows[0].Value != "Off" {
		t.Fatalf("unexpected nil card: %+v", nilCard)
	}

	dm, err := NewDownloadManager(FolderConfig{Downloads: t.TempDir()}, t.TempDir(), http.DefaultClient)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(time.Second)

	dm.mu.Lock()
	dm.jobs["done1"] = &jobRecord{
		Job: DownloadJob{
			ID:     "done1",
			Name:   "Sample.Movie.<1080p>.mkv",
			Size:   2 << 30,
			State:  "finished",
			DoneAt: time.Now().Add(-5 * time.Minute).Unix(),
		},
		Filename: "Sample.Movie.<1080p>.mkv",
	}
	dm.mu.Unlock()

	card := BuildHomeCard(dm)
	if len(card.Rows) != 2 {
		t.Fatalf("expected 2 rows (idle + 1 recent), got %d: %+v", len(card.Rows), card.Rows)
	}
	if card.Rows[0].Value != "0" || card.Rows[0].Link != holyarrsDownloadsLink {
		t.Fatalf("unexpected idle row: %+v", card.Rows[0])
	}
	if card.Rows[1].Value != "Done" || strings.ContainsAny(card.Rows[1].Text, "<>") {
		t.Fatalf("expected sanitized Done row without angle brackets, got %+v", card.Rows[1])
	}
}

func TestBuildHomeCardActiveRespectsCheckCardLimits(t *testing.T) {
	dm, err := NewDownloadManager(FolderConfig{Downloads: t.TempDir()}, t.TempDir(), http.DefaultClient)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(time.Second)

	dm.mu.Lock()
	for i := range 10 {
		id := string(rune('a' + i))
		dm.jobs[id] = &jobRecord{
			Job: DownloadJob{
				ID:       id,
				Name:     strings.Repeat("VeryLongTitle<Tag>\n", 20),
				Size:     4 << 30,
				Progress: 0.42,
				Speed:    12 << 20,
				ETA:      125,
				State:    "downloading",
				AddedAt:  time.Now().Unix() + int64(i),
			},
			BytesDone: 1800 << 20,
		}
	}
	dm.mu.Unlock()

	card := BuildHomeCard(dm)
	if len(card.Rows) > maxCardRows || len(card.Rows) != maxActiveCardRows+1 {
		t.Fatalf("expected %d rows (6 active + 1 overflow), got %d", maxActiveCardRows+1, len(card.Rows))
	}
	for i, r := range card.Rows {
		if utf8.RuneCountInString(r.Value) > maxCardValueRunes || strings.ContainsAny(r.Value, "<>\n\r\t") {
			t.Fatalf("row %d invalid value: %q", i, r.Value)
		}
		if utf8.RuneCountInString(r.Text) > maxCardTextRunes || strings.ContainsAny(r.Text, "<>") {
			t.Fatalf("row %d invalid text: %q", i, r.Text)
		}
		if utf8.RuneCountInString(r.Sub) > maxCardTextRunes || strings.ContainsAny(r.Sub, "<>") {
			t.Fatalf("row %d invalid sub: %q", i, r.Sub)
		}
		if r.Link != holyarrsDownloadsLink {
			t.Fatalf("row %d invalid link: %q", i, r.Link)
		}
	}
}

func TestManifestActionsExcludePagesAdd(t *testing.T) {
	raw, err := os.ReadFile("holyarrs-plugin.json")
	if err != nil {
		t.Fatalf("read holyarrs-plugin.json: %v", err)
	}
	var m struct {
		Access struct {
			Actions []string `json:"actions"`
		} `json:"access"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("parse holyarrs-plugin.json: %v", err)
	}
	for _, a := range m.Access.Actions {
		if a == "pages.add" {
			t.Fatalf("unexpected pages.add action in manifest: %v", m.Access.Actions)
		}
	}
}

func TestDownloadManagerNotifiesOnProgressAndFinish(t *testing.T) {
	payloadBytes := []byte(strings.Repeat("A", 128<<10))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		_, _ = w.Write(payloadBytes)
	}))
	defer srv.Close()

	dm, err := NewDownloadManager(FolderConfig{Downloads: t.TempDir()}, t.TempDir(), srv.Client())
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(time.Second)

	var changes atomic.Int64
	dm.SetOnChange(func() {
		changes.Add(1)
	})

	sp, _ := json.Marshal(StreamPayload{ID: "n1", URL: srv.URL + "/video.mp4", Title: "Test Notify", Size: int64(len(payloadBytes))})
	id, err := dm.Add(t.Context(), AddJob{Name: "Test Notify", File: sp})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if j, ok := dm.Get(id); ok && j.State == "finished" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if changes.Load() < 2 {
		t.Fatalf("expected multiple onChange notifications, got %d", changes.Load())
	}
}

