package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	holyarrsDownloadsLink = "/downloads"

	maxCardRows       = 20
	maxCardTextRunes  = 200
	maxCardValueRunes = 12
	maxActiveCardRows = 6
	maxIdleRecentRows = 3
)

// HomeCard matches HolyArrs hooks.Card for PUT /api/v1/plugin-hooks/home-widget.
type HomeCard struct {
	Title string        `json:"title"`
	Rows  []HomeCardRow `json:"rows"`
}

// HomeCardRow matches HolyArrs hooks.CardRow.
type HomeCardRow struct {
	Value string `json:"value,omitempty"`
	Text  string `json:"text"`
	Sub   string `json:"sub,omitempty"`
	Link  string `json:"link,omitempty"`
}

// BuildHomeCard constructs a HolyArrs Home widget card summarizing active and recent HTTP downloads.
func BuildHomeCard(dm *DownloadManager) HomeCard {
	card := HomeCard{
		Title: "Stremnab Downloads",
		Rows:  make([]HomeCardRow, 0, 8),
	}
	if dm == nil {
		card.Rows = append(card.Rows, HomeCardRow{
			Value: "Off",
			Text:  "HTTP downloader not active",
			Sub:   "Enable HTTP downloads in Stremnab settings.",
			Link:  holyarrsDownloadsLink,
		})
		return card
	}

	snap := dm.Snapshot()
	var active, done []jobRecord
	var totalSpeed int64
	for _, r := range snap {
		switch r.Job.State {
		case "downloading", "queued", "paused":
			active = append(active, r)
			if r.Job.State == "downloading" && r.Job.Speed > 0 {
				totalSpeed += r.Job.Speed
			}
		default:
			done = append(done, r)
		}
	}

	if len(active) > 0 {
		limit := min(len(active), maxActiveCardRows)
		for i := range limit {
			r := active[i]
			card.Rows = append(card.Rows, HomeCardRow{
				Value: sanitizeCardValue(jobBadgeValue(r.Job)),
				Text:  sanitizeCardText(jobDisplayName(r), maxCardTextRunes),
				Sub:   sanitizeCardText(jobSubLine(r), maxCardTextRunes),
				Link:  holyarrsDownloadsLink,
			})
		}
		if len(active) > limit && len(card.Rows) < maxCardRows {
			card.Rows = append(card.Rows, HomeCardRow{
				Value: sanitizeCardValue(fmt.Sprintf("+%d", len(active)-limit)),
				Text:  "More active HTTP downloads",
				Sub:   sanitizeCardText(summaryFooter(len(active), len(done), totalSpeed), maxCardTextRunes),
				Link:  holyarrsDownloadsLink,
			})
		} else if len(card.Rows) < maxCardRows {
			card.Rows = append(card.Rows, HomeCardRow{
				Value: sanitizeCardValue(strconv.Itoa(len(active))),
				Text:  "Open HolyArrs Downloads",
				Sub:   sanitizeCardText(summaryFooter(len(active), len(done), totalSpeed), maxCardTextRunes),
				Link:  holyarrsDownloadsLink,
			})
		}
		return card
	}

	card.Rows = append(card.Rows, HomeCardRow{
		Value: "0",
		Text:  "No active HTTP downloads",
		Sub:   "Open HolyArrs Downloads for active queue and history.",
		Link:  holyarrsDownloadsLink,
	})
	recentLimit := min(len(done), maxIdleRecentRows)
	for i := range recentLimit {
		if len(card.Rows) >= maxCardRows {
			break
		}
		r := done[i]
		val := "Done"
		if r.Job.State == "failed" {
			val = "Failed"
		}
		card.Rows = append(card.Rows, HomeCardRow{
			Value: sanitizeCardValue(val),
			Text:  sanitizeCardText(jobDisplayName(r), maxCardTextRunes),
			Sub:   sanitizeCardText(jobSubLine(r), maxCardTextRunes),
			Link:  holyarrsDownloadsLink,
		})
	}
	return card
}

func summaryFooter(activeCount, historyCount int, totalSpeed int64) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("%d active", activeCount))
	if totalSpeed > 0 {
		parts = append(parts, formatBytes(totalSpeed)+"/s total")
	}
	if historyCount > 0 {
		parts = append(parts, fmt.Sprintf("%d in history", historyCount))
	}
	return strings.Join(parts, " · ")
}

func jobBadgeValue(j DownloadJob) string {
	switch j.State {
	case "queued":
		return "Queued"
	case "paused":
		return "Paused"
	case "finished":
		return "Done"
	case "failed":
		return "Failed"
	default:
		if j.Size > 0 || j.Progress > 0 {
			pct := int(j.Progress * 100)
			if pct < 0 {
				pct = 0
			} else if pct > 99 {
				pct = 99
			}
			return fmt.Sprintf("%d%%", pct)
		}
		return "DL"
	}
}

func jobDisplayName(r jobRecord) string {
	if s := strings.TrimSpace(r.Filename); s != "" {
		return s
	}
	if s := strings.TrimSpace(r.Job.Name); s != "" {
		return s
	}
	return r.Job.ID
}

func jobSubLine(r jobRecord) string {
	j := r.Job
	switch j.State {
	case "downloading":
		var parts []string
		if j.Size > 0 {
			written := r.BytesDone
			if written == 0 && j.Progress > 0 {
				written = int64(float64(j.Size) * j.Progress)
			}
			parts = append(parts, fmt.Sprintf("%s / %s", formatBytes(written), formatBytes(j.Size)))
		} else if r.BytesDone > 0 {
			parts = append(parts, formatBytes(r.BytesDone)+" downloaded")
		} else if j.Detail != "" {
			parts = append(parts, j.Detail)
		}
		if j.Speed > 0 {
			parts = append(parts, formatBytes(j.Speed)+"/s")
		}
		if j.ETA > 0 {
			parts = append(parts, "ETA "+formatDuration(j.ETA))
		}
		if len(parts) == 0 {
			return "Downloading"
		}
		return strings.Join(parts, " · ")
	case "queued":
		if j.Size > 0 {
			return fmt.Sprintf("Queued · %s", formatBytes(j.Size))
		}
		return "Queued for download"
	case "paused":
		if j.Size > 0 {
			return fmt.Sprintf("Paused · %d%% of %s", int(j.Progress*100), formatBytes(j.Size))
		}
		return "Paused"
	case "finished":
		var parts []string
		if j.Size > 0 {
			parts = append(parts, formatBytes(j.Size))
		}
		if j.DoneAt > 0 {
			parts = append(parts, formatAge(time.Unix(j.DoneAt, 0)))
		}
		if len(parts) == 0 {
			return "Completed"
		}
		return strings.Join(parts, " · ")
	case "failed":
		if j.Detail != "" {
			return j.Detail
		}
		return "Download failed"
	default:
		return j.State
	}
}

// sanitizeCardText removes markup angle brackets and control characters per HolyArrs CheckCard rules.
func sanitizeCardText(s string, maxRunes int) string {
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '<' || r == '>':
			return ' '
		case r == '\n' || r == '\r' || r == '\t':
			return ' '
		case r < 0x20 || r == 0x7f:
			return -1
		default:
			return r
		}
	}, s)
	s = strings.TrimSpace(strings.Join(strings.Fields(s), " "))
	if s == "" {
		return "Stremnab"
	}
	return clipRunes(s, maxRunes)
}

func sanitizeCardValue(s string) string {
	s = sanitizeCardText(s, maxCardValueRunes)
	if s == "" {
		return "-"
	}
	return s
}

func clipRunes(s string, limit int) string {
	if limit <= 0 || utf8.RuneCountInString(s) <= limit {
		return s
	}
	runes := []rune(s)
	if limit <= 1 {
		return string(runes[:limit])
	}
	return strings.TrimSpace(string(runes[:limit-1])) + "…"
}

func formatBytes(b int64) string {
	if b <= 0 {
		return "0 B"
	}
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit && exp < 4; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %ciB", float64(b)/float64(div), "KMGT"[exp])
}

func formatDuration(sec int64) string {
	if sec <= 0 {
		return ""
	}
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	m := sec / 60
	s := sec % 60
	if m < 60 {
		return fmt.Sprintf("%dm %02ds", m, s)
	}
	h := m / 60
	m = m % 60
	return fmt.Sprintf("%dh %02dm", h, m)
}

func formatAge(at time.Time) string {
	d := time.Since(at)
	if d < time.Minute {
		return "just now"
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	}
	return at.UTC().Format("2006-01-02 15:04 UTC")
}

// sortJobRecords orders active transfers first (newest AddedAt first), then history (newest DoneAt/AddedAt first).
func sortJobRecords(recs []jobRecord) {
	rank := func(state string) int {
		switch state {
		case "downloading":
			return 0
		case "queued":
			return 1
		case "paused":
			return 2
		case "failed":
			return 3
		default:
			return 4
		}
	}
	sort.SliceStable(recs, func(i, j int) bool {
		ri, rj := rank(recs[i].Job.State), rank(recs[j].Job.State)
		if ri != rj {
			return ri < rj
		}
		ti := recs[i].Job.DoneAt
		if ti == 0 {
			ti = recs[i].Job.AddedAt
		}
		tj := recs[j].Job.DoneAt
		if tj == 0 {
			tj = recs[j].Job.AddedAt
		}
		if ti != tj {
			return ti > tj
		}
		return recs[i].Job.ID > recs[j].Job.ID
	})
}
