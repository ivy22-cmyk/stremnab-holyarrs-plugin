package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxBridgeResponseBytes = 16 << 20 // 16 MiB cap for Torznab XML from Stremnab
	maxCachedStreams       = 2000     // bounded stream lookup cache for /get
	bridgeRequestTimeout   = 30 * time.Second
)

var (
	hexHashRe    = regexp.MustCompile(`(?i)^[0-9a-f]{40}$`)
	base32HashRe = regexp.MustCompile(`(?i)^[a-z2-7]{32}$`)
)

// BridgeConfig holds settings for connecting to a self-hosted Stremnab server.
type BridgeConfig struct {
	StremnabURL    string
	StremnabAPIKey string
	EnableHTTP     bool
	EnableTorrents bool
	DataDir        string
}

// StreamPayload is the descriptor served at plugin://stremnab/get?id=... and passed
// via AddJob.File to the downloader hook.
type StreamPayload struct {
	ID        string            `json:"id"`
	URL       string            `json:"url"`
	Filename  string            `json:"filename,omitempty"`
	Title     string            `json:"title"`
	Size      int64             `json:"size,omitempty"`
	MediaType string            `json:"media_type,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	IMDbID    string            `json:"imdb_id,omitempty"`
	CreatedAt int64             `json:"created_at"`
}

// ResolvedStream is a normalized Torznab item produced by the bridge.
type ResolvedStream struct {
	ID         string
	Kind       string // "http" or "torrent"
	Title      string
	Filename   string
	Size       int64
	URL        string
	InfoHash   string
	Magnet     string
	Seeders    *int
	IMDbID     string
	TVDbID     string
	Season     string
	Episode    string
	Categories []string
}

// StremnabBridge queries a self-hosted Stremnab Torznab server and implements
// HolyArrs's releases provider hook.
type StremnabBridge struct {
	cfg        BridgeConfig
	httpClient *http.Client

	mu      sync.Mutex
	cache   map[string]StreamPayload
	order   []string
	storeFP string
}

// NewStremnabBridge constructs a StremnabBridge and reloads persisted stream
// descriptors from HOLYARRS_PLUGIN_DATA.
func NewStremnabBridge(cfg BridgeConfig, client *http.Client) *StremnabBridge {
	if client == nil {
		client = &http.Client{Timeout: bridgeRequestTimeout}
	}
	b := &StremnabBridge{
		cfg:        cfg,
		httpClient: client,
		cache:      make(map[string]StreamPayload),
	}
	if cfg.DataDir != "" {
		b.storeFP = filepath.Join(cfg.DataDir, "streams.json")
		b.loadCache()
	}
	return b
}

// NormalizeServerURL cleans a self-hosted Stremnab server base URL.
func NormalizeServerURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return ""
	}
	u.Scheme = scheme
	u.Fragment = ""
	u.RawQuery = ""
	u.Path = strings.TrimRight(u.Path, "/")
	if strings.HasSuffix(strings.ToLower(u.Path), "/api") {
		u.Path = u.Path[:len(u.Path)-len("/api")]
	}
	return strings.TrimRight(u.String(), "/")
}

// HandleFeedCall processes a HolyArrs releases hook request (plugin://stremnab).
func (b *StremnabBridge) HandleFeedCall(ctx context.Context, call FeedCall) FeedAnswer {
	switch call.Path {
	case "/api", "/api/":
		return b.handleTorznabAPI(ctx, call.Query)
	case "/get":
		return b.handleGetStream(call.Query)
	default:
		return FeedAnswer{
			Status: http.StatusNotFound,
			Type:   "text/plain",
			Body:   []byte("not found"),
		}
	}
}

func (b *StremnabBridge) handleTorznabAPI(ctx context.Context, rawQuery string) FeedAnswer {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return torznabError(http.StatusBadRequest, 200, "invalid query parameters")
	}
	action := strings.ToLower(strings.TrimSpace(q.Get("t")))
	if action == "caps" {
		body, err := marshalCapsXML()
		if err != nil {
			return torznabError(http.StatusInternalServerError, 900, "failed to encode caps")
		}
		return FeedAnswer{Status: http.StatusOK, Type: "application/xml; charset=utf-8", Body: body}
	}

	if b.cfg.StremnabURL == "" {
		body, err := marshalTorznabRSS(nil)
		if err != nil {
			return torznabError(http.StatusInternalServerError, 900, "failed to encode rss")
		}
		return FeedAnswer{Status: http.StatusOK, Type: "application/rss+xml; charset=utf-8", Body: body}
	}

	var items []ResolvedStream
	cat := strings.TrimSpace(q.Get("cat"))
	imdbDigits := normalizeIMDbDigits(q.Get("imdbid"))
	tvdbID := strings.TrimSpace(q.Get("tvdbid"))
	season := strings.TrimSpace(q.Get("season"))
	ep := strings.TrimSpace(q.Get("ep"))
	queryText := strings.TrimSpace(q.Get("q"))

	switch action {
	case "movie":
		if imdbDigits != "" || queryText != "" {
			items, err = b.queryBridge(ctx, bridgeQuery{
				Action:     "movie",
				IMDbDigits: imdbDigits,
				Query:      queryText,
				Cat:        cat,
			})
		}
	case "tvsearch":
		if imdbDigits != "" || tvdbID != "" || queryText != "" {
			items, err = b.queryBridge(ctx, bridgeQuery{
				Action:     "tvsearch",
				IMDbDigits: imdbDigits,
				TVDbID:     tvdbID,
				Season:     season,
				Ep:         ep,
				Query:      queryText,
				Cat:        cat,
			})
		}
	case "search", "":
		if queryText != "" || imdbDigits != "" || tvdbID != "" {
			items, err = b.queryBridge(ctx, bridgeQuery{
				Action:     "search",
				IMDbDigits: imdbDigits,
				TVDbID:     tvdbID,
				Season:     season,
				Ep:         ep,
				Query:      queryText,
				Cat:        cat,
			})
		}
		// Empty t=search (HolyArrs feed/connectivity check) returns a valid empty RSS channel.
	default:
		return torznabError(http.StatusBadRequest, 202, "unsupported search function")
	}

	if err != nil {
		log.Printf("bridge: action=%q url=%q query=%q items=0 torrent=0 http=0 err=%v", action, b.cfg.StremnabURL, rawQuery, err)
		return torznabError(http.StatusBadGateway, 900, "stremnab server query failed: "+err.Error())
	}

	var torrentCount, httpCount int
	for _, it := range items {
		if it.Kind == "http" {
			httpCount++
		} else {
			torrentCount++
		}
	}
	log.Printf("bridge: action=%q url=%q query=%q items=%d torrent=%d http=%d err=<nil>",
		action, b.cfg.StremnabURL, rawQuery, len(items), torrentCount, httpCount)

	body, err := marshalTorznabRSS(items)
	if err != nil {
		return torznabError(http.StatusInternalServerError, 900, "failed to encode rss")
	}
	return FeedAnswer{Status: http.StatusOK, Type: "application/rss+xml; charset=utf-8", Body: body}
}

func (b *StremnabBridge) handleGetStream(rawQuery string) FeedAnswer {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return FeedAnswer{Status: http.StatusBadRequest, Type: "text/plain", Body: []byte("bad query")}
	}
	id := strings.TrimSpace(q.Get("id"))
	if id == "" {
		return FeedAnswer{Status: http.StatusBadRequest, Type: "text/plain", Body: []byte("missing id")}
	}
	payload, ok := b.getCached(id)
	if !ok {
		return FeedAnswer{Status: http.StatusNotFound, Type: "text/plain", Body: []byte("stream not found or expired")}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return FeedAnswer{Status: http.StatusInternalServerError, Type: "text/plain", Body: []byte("marshal error")}
	}
	return FeedAnswer{Status: http.StatusOK, Type: "application/json", Body: raw}
}

type bridgeQuery struct {
	Action     string
	IMDbDigits string
	TVDbID     string
	Season     string
	Ep         string
	Query      string
	Cat        string
}

type torznabRSSInDoc struct {
	Items []struct {
		Title      string   `xml:"title"`
		GUID       string   `xml:"guid"`
		Link       string   `xml:"link"`
		Size       string   `xml:"size"`
		Categories []string `xml:"category"`
		Enclosure  struct {
			URL    string `xml:"url,attr"`
			Length string `xml:"length,attr"`
			Type   string `xml:"type,attr"`
		} `xml:"enclosure"`
		Attrs []struct {
			Name  string `xml:"name,attr"`
			Value string `xml:"value,attr"`
		} `xml:"http://torznab.com/schemas/2015/feed attr"`
	} `xml:"channel>item"`
}

func (b *StremnabBridge) queryBridge(ctx context.Context, bq bridgeQuery) ([]ResolvedStream, error) {
	v := url.Values{}
	v.Set("t", bq.Action)
	if bq.IMDbDigits != "" {
		v.Set("imdbid", bq.IMDbDigits)
	}
	if bq.TVDbID != "" {
		v.Set("tvdbid", bq.TVDbID)
	}
	if bq.Season != "" {
		v.Set("season", bq.Season)
	}
	if bq.Ep != "" {
		v.Set("ep", bq.Ep)
	}
	if bq.Query != "" {
		v.Set("q", bq.Query)
	}
	if bq.Cat != "" {
		v.Set("cat", bq.Cat)
	}
	if b.cfg.StremnabAPIKey != "" {
		v.Set("apikey", b.cfg.StremnabAPIKey)
	}

	mediaType := "movie"
	if bq.Action == "tvsearch" {
		mediaType = "series"
	}

	reqCtx, cancel := context.WithTimeout(ctx, bridgeRequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, b.cfg.StremnabURL+"/api?"+v.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "HolyArrs-Stremnab/1.0")
	if b.cfg.StremnabAPIKey != "" {
		req.Header.Set("X-API-Key", b.cfg.StremnabAPIKey)
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		log.Printf("bridge: request to %s failed: %v", b.cfg.StremnabURL, err)
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		log.Printf("bridge: %s returned HTTP %d", b.cfg.StremnabURL, resp.StatusCode)
		return nil, errors.New("upstream HTTP " + strconv.Itoa(resp.StatusCode))
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBridgeResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBridgeResponseBytes {
		return nil, errors.New("bridge response exceeded 16 MiB limit")
	}

	var doc torznabRSSInDoc
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, err
	}

	var out []ResolvedStream
	seen := make(map[string]bool)
	for _, it := range doc.Items {
		title := sanitizeTitleLine(it.Title)
		if title == "" {
			continue
		}

		size := parsePositiveInt64(it.Enclosure.Length)
		if size == 0 {
			size = parsePositiveInt64(it.Size)
		}

		var infoHash, magnetURL, itemIMDb, itemTVDb, itemSeason, itemEp string
		var seeders *int
		var categories []string
		catSeen := make(map[string]bool)
		addCategory := func(raw string) {
			c := strings.TrimSpace(raw)
			if c != "" && !catSeen[c] {
				catSeen[c] = true
				categories = append(categories, c)
			}
		}
		for _, c := range it.Categories {
			addCategory(c)
		}
		for _, a := range it.Attrs {
			switch strings.ToLower(strings.TrimSpace(a.Name)) {
			case "size":
				if size == 0 {
					size = parsePositiveInt64(a.Value)
				}
			case "infohash":
				if norm, ok := normalizeInfoHash(a.Value); ok {
					infoHash = norm
				}
			case "magneturl":
				magnetURL = strings.TrimSpace(a.Value)
			case "seeders":
				if n, err := strconv.Atoi(strings.TrimSpace(a.Value)); err == nil && n >= 0 {
					seeders = &n
				}
			case "imdb", "imdbid":
				if norm := normalizeIMDbDigits(a.Value); norm != "" {
					itemIMDb = norm
				}
			case "tvdbid":
				if v := strings.TrimSpace(a.Value); v != "" {
					itemTVDb = v
				}
			case "season":
				if v := strings.TrimSpace(a.Value); v != "" {
					itemSeason = v
				}
			case "episode":
				if v := strings.TrimSpace(a.Value); v != "" {
					itemEp = v
				}
			case "category":
				addCategory(a.Value)
			}
		}
		if itemIMDb == "" {
			itemIMDb = bq.IMDbDigits
		}
		if itemTVDb == "" {
			itemTVDb = bq.TVDbID
		}
		if itemSeason == "" {
			itemSeason = bq.Season
		}
		if itemEp == "" {
			itemEp = bq.Ep
		}

		encURL := strings.TrimSpace(it.Enclosure.URL)
		itemLink := strings.TrimSpace(it.Link)
		link := encURL
		if link == "" {
			link = itemLink
		}
		if link == "" {
			if strings.HasPrefix(strings.ToLower(magnetURL), "magnet:") {
				link = magnetURL
			} else if infoHash != "" {
				link = buildMagnetURI(infoHash, title)
			}
		}
		if link == "" {
			continue
		}

		var directMagnet string
		for _, candidate := range []string{encURL, itemLink, magnetURL} {
			if strings.HasPrefix(strings.ToLower(candidate), "magnet:") {
				directMagnet = candidate
				break
			}
		}

		lowerLink := strings.ToLower(link)
		isHTTP := strings.HasPrefix(lowerLink, "http://") || strings.HasPrefix(lowerLink, "https://")
		hasMagnetLink := strings.HasPrefix(strings.ToLower(encURL), "magnet:") ||
			strings.HasPrefix(strings.ToLower(itemLink), "magnet:")
		hasDotTorrent := isTorrentURL(encURL) || isTorrentURL(itemLink)
		isTorrent := hasMagnetLink ||
			hasDotTorrent ||
			(!isHTTP && (directMagnet != "" || infoHash != "" || strings.EqualFold(it.Enclosure.Type, "application/x-bittorrent")))

		if isTorrent {
			if !b.cfg.EnableTorrents {
				continue
			}
			magnet := directMagnet
			if magnet == "" && infoHash != "" {
				magnet = buildMagnetURI(strings.ToLower(infoHash), title)
			}
			if magnet == "" && !hasDotTorrent {
				continue
			}
			if infoHash == "" && magnet != "" {
				infoHash = extractHashFromMagnet(magnet)
			}
			if seeders == nil || *seeders <= 0 {
				one := 1
				seeders = &one
			}
			key := "torrent:" + strings.ToLower(infoHash)
			if infoHash == "" {
				if magnet != "" {
					key = "torrent:" + shortHash(magnet)
				} else {
					key = "torrent:" + shortHash(link)
				}
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			id := infoHash
			if id == "" {
				if magnet != "" {
					id = shortHash(magnet)
				} else {
					id = shortHash(link)
				}
			}
			out = append(out, ResolvedStream{
				ID:         id,
				Kind:       "torrent",
				Title:      title,
				Size:       size,
				URL:        link,
				InfoHash:   infoHash,
				Magnet:     magnet,
				Seeders:    seeders,
				IMDbID:     itemIMDb,
				TVDbID:     itemTVDb,
				Season:     itemSeason,
				Episode:    itemEp,
				Categories: categories,
			})
			continue
		}

		if strings.HasPrefix(lowerLink, "http://") || strings.HasPrefix(lowerLink, "https://") {
			if !b.cfg.EnableHTTP {
				continue
			}
			id := shortHash("bridge|" + link + "|" + title)
			key := "http:" + id
			if seen[key] {
				continue
			}
			seen[key] = true
			b.putCached(StreamPayload{
				ID:        id,
				URL:       link,
				Filename:  title,
				Title:     title,
				Size:      size,
				MediaType: mediaType,
				IMDbID:    itemIMDb,
				CreatedAt: time.Now().Unix(),
			})
			out = append(out, ResolvedStream{
				ID:         id,
				Kind:       "http",
				Title:      title,
				Filename:   title,
				Size:       size,
				URL:        link,
				Seeders:    seeders,
				IMDbID:     itemIMDb,
				TVDbID:     itemTVDb,
				Season:     itemSeason,
				Episode:    itemEp,
				Categories: categories,
			})
		}
	}
	return out, nil
}

func parsePositiveInt64(raw string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

func isTorrentURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return strings.HasSuffix(strings.ToLower(u.Path), ".torrent")
}

func sanitizeTitleLine(s string) string {
	s = strings.TrimSpace(s)
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
}

func normalizeIMDbDigits(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	s = strings.TrimPrefix(s, "tt")
	if s == "" {
		return ""
	}
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return ""
		}
	}
	return s
}

func normalizeInfoHash(raw string) (string, bool) {
	h := strings.TrimSpace(raw)
	if hexHashRe.MatchString(h) {
		return strings.ToLower(h), true
	}
	if base32HashRe.MatchString(h) {
		return strings.ToUpper(h), true
	}
	return "", false
}

func extractHashFromMagnet(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	for _, xt := range u.Query()["xt"] {
		if h, ok := strings.CutPrefix(strings.ToLower(xt), "urn:btih:"); ok {
			if norm, valid := normalizeInfoHash(h); valid {
				return norm
			}
		}
	}
	return ""
}

func buildMagnetURI(infoHash, displayName string) string {
	var sb strings.Builder
	sb.WriteString("magnet:?xt=urn:btih:")
	sb.WriteString(infoHash)
	if displayName != "" {
		sb.WriteString("&dn=")
		sb.WriteString(url.QueryEscape(displayName))
	}
	return sb.String()
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:12])
}

func (b *StremnabBridge) putCached(p StreamPayload) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.cache[p.ID]; !exists {
		b.order = append(b.order, p.ID)
		for len(b.order) > maxCachedStreams {
			evict := b.order[0]
			b.order = b.order[1:]
			delete(b.cache, evict)
		}
	}
	b.cache[p.ID] = p
	b.saveCacheLocked()
}

func (b *StremnabBridge) getCached(id string) (StreamPayload, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.cache[id]
	return p, ok
}

func (b *StremnabBridge) loadCache() {
	if b.storeFP == "" {
		return
	}
	raw, err := os.ReadFile(b.storeFP)
	if err != nil {
		return
	}
	var items []StreamPayload
	if err := json.Unmarshal(raw, &items); err != nil {
		return
	}
	for _, it := range items {
		if it.ID == "" || it.URL == "" {
			continue
		}
		b.cache[it.ID] = it
		b.order = append(b.order, it.ID)
	}
}

func (b *StremnabBridge) saveCacheLocked() {
	if b.storeFP == "" {
		return
	}
	items := make([]StreamPayload, 0, len(b.order))
	for _, id := range b.order {
		if p, ok := b.cache[id]; ok {
			items = append(items, p)
		}
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return
	}
	tmp := b.storeFP + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, b.storeFP)
}

// --- Torznab XML serialization ---

type torznabCapsDoc struct {
	XMLName xml.Name `xml:"caps"`
	Limits  struct {
		Max     int `xml:"max,attr"`
		Default int `xml:"default,attr"`
	} `xml:"limits"`
	Searching struct {
		Search      torznabSearchCap `xml:"search"`
		TVSearch    torznabSearchCap `xml:"tv-search"`
		MovieSearch torznabSearchCap `xml:"movie-search"`
	} `xml:"searching"`
	Categories struct {
		Category []torznabCategory `xml:"category"`
	} `xml:"categories"`
}

type torznabSearchCap struct {
	Available       string `xml:"available,attr"`
	SupportedParams string `xml:"supportedParams,attr"`
}

type torznabCategory struct {
	ID   int    `xml:"id,attr"`
	Name string `xml:"name,attr"`
}

func marshalCapsXML() ([]byte, error) {
	var doc torznabCapsDoc
	doc.Limits.Max = 100
	doc.Limits.Default = 100
	doc.Searching.Search = torznabSearchCap{Available: "yes", SupportedParams: "q"}
	doc.Searching.TVSearch = torznabSearchCap{Available: "yes", SupportedParams: "q,imdbid,tvdbid,season,ep"}
	doc.Searching.MovieSearch = torznabSearchCap{Available: "yes", SupportedParams: "q,imdbid"}
	doc.Categories.Category = []torznabCategory{
		{ID: 2000, Name: "Movies"},
		{ID: 5000, Name: "TV"},
	}
	out, err := xml.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append([]byte(xml.Header), out...), nil
}

type torznabRSSDoc struct {
	XMLName xml.Name          `xml:"rss"`
	Version string            `xml:"version,attr"`
	Xmlns   string            `xml:"xmlns:torznab,attr"`
	Channel torznabRSSChannel `xml:"channel"`
}

type torznabRSSChannel struct {
	Title string           `xml:"title"`
	Items []torznabRSSItem `xml:"item"`
}

type torznabRSSItem struct {
	Title     string             `xml:"title"`
	GUID      torznabGUID        `xml:"guid"`
	Link      string             `xml:"link"`
	Size      int64              `xml:"size,omitempty"`
	PubDate   string             `xml:"pubDate"`
	Enclosure torznabEnclosure   `xml:"enclosure"`
	Attrs     []torznabAttribute `xml:"torznab:attr"`
}

type torznabGUID struct {
	IsPermaLink string `xml:"isPermaLink,attr"`
	Value       string `xml:",chardata"`
}

type torznabEnclosure struct {
	URL    string `xml:"url,attr"`
	Length int64  `xml:"length,attr"`
	Type   string `xml:"type,attr"`
}

type torznabAttribute struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

func marshalTorznabRSS(items []ResolvedStream) ([]byte, error) {
	now := time.Now().UTC().Format(time.RFC1123Z)
	doc := torznabRSSDoc{
		Version: "2.0",
		Xmlns:   "http://torznab.com/schemas/2015/feed",
		Channel: torznabRSSChannel{
			Title: "Stremnab",
			Items: make([]torznabRSSItem, 0, len(items)),
		},
	}

	for _, it := range items {
		var link, encType, guid string
		attrs := make([]torznabAttribute, 0, 8+len(it.Categories))
		for _, cat := range it.Categories {
			attrs = append(attrs, torznabAttribute{Name: "category", Value: cat})
		}
		if it.Size > 0 {
			attrs = append(attrs, torznabAttribute{Name: "size", Value: strconv.FormatInt(it.Size, 10)})
		}
		if it.IMDbID != "" {
			attrs = append(attrs, torznabAttribute{Name: "imdbid", Value: it.IMDbID})
		}
		if it.TVDbID != "" {
			attrs = append(attrs, torznabAttribute{Name: "tvdbid", Value: it.TVDbID})
		}
		if it.Season != "" {
			attrs = append(attrs, torznabAttribute{Name: "season", Value: it.Season})
		}
		if it.Episode != "" {
			attrs = append(attrs, torznabAttribute{Name: "episode", Value: it.Episode})
		}
		if it.Kind == "http" {
			if it.Seeders != nil {
				attrs = append(attrs, torznabAttribute{Name: "seeders", Value: strconv.Itoa(*it.Seeders)})
			}
			link = "plugin://stremnab/get?id=" + url.QueryEscape(it.ID)
			encType = "application/x-stremio-http"
			guid = "stremnab-http-" + it.ID
		} else {
			seedersVal := 1
			if it.Seeders != nil && *it.Seeders > 0 {
				seedersVal = *it.Seeders
			}
			attrs = append(attrs, torznabAttribute{Name: "seeders", Value: strconv.Itoa(seedersVal)})
			magnet := it.Magnet
			if magnet == "" {
				if normHash, ok := normalizeInfoHash(it.InfoHash); ok {
					magnet = buildMagnetURI(strings.ToLower(normHash), it.Title)
				}
			}
			if magnet != "" {
				link = magnet
				attrs = append(attrs, torznabAttribute{Name: "magneturl", Value: magnet})
			} else if isTorrentURL(it.URL) {
				link = it.URL
			} else {
				continue
			}
			encType = "application/x-bittorrent"
			guid = "stremnab-bt-" + it.ID
			if hexHashRe.MatchString(it.InfoHash) {
				attrs = append(attrs, torznabAttribute{Name: "infohash", Value: strings.ToLower(it.InfoHash)})
			}
		}

		doc.Channel.Items = append(doc.Channel.Items, torznabRSSItem{
			Title:   it.Title,
			GUID:    torznabGUID{IsPermaLink: "false", Value: guid},
			Link:    link,
			Size:    it.Size,
			PubDate: now,
			Enclosure: torznabEnclosure{
				URL:    link,
				Length: it.Size,
				Type:   encType,
			},
			Attrs: attrs,
		})
	}

	out, err := xml.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append([]byte(xml.Header), out...), nil
}

type torznabErrorDoc struct {
	XMLName     xml.Name `xml:"error"`
	Code        int      `xml:"code,attr"`
	Description string   `xml:"description,attr"`
}

func torznabError(status, code int, desc string) FeedAnswer {
	b, _ := xml.Marshal(torznabErrorDoc{Code: code, Description: desc})
	return FeedAnswer{
		Status: status,
		Type:   "application/xml; charset=utf-8",
		Body:   append([]byte(xml.Header), b...),
	}
}
