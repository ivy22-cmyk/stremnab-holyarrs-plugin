package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNormalizeServerURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"http://stremnab:8787/", "http://stremnab:8787"},
		{"http://stremnab:8787/api", "http://stremnab:8787"},
		{"https://stremnab.example.com/sub/api/", "https://stremnab.example.com/sub"},
		{"invalid://host", ""},
		{"", ""},
	}
	for _, tc := range cases {
		if got := NormalizeServerURL(tc.in); got != tc.want {
			t.Fatalf("NormalizeServerURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestStremnabBridgeMovieSeriesAndGet(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-API-Key") != "test-key" {
			t.Fatalf("expected X-API-Key header, got %q", r.Header.Get("X-API-Key"))
		}
		w.Header().Set("Content-Type", "application/xml")
		switch r.URL.Query().Get("t") {
		case "movie":
			if r.URL.Query().Get("imdbid") != "0000001" {
				t.Fatalf("unexpected imdbid: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>Big.Buck.Bunny.2008.2160p.WEB-DL.mkv</title>
      <link>https://example-addon.local/resolve/stream/KEY/file.mkv</link>
      <size>15000000000</size>
      <enclosure url="https://example-addon.local/resolve/stream/KEY/file.mkv" length="15000000000" type="application/x-bittorrent"/>
      <torznab:attr name="size" value="15000000000"/>
    </item>
    <item>
      <title>Big.Buck.Bunny.2008.1080p.BluRay.x264-GRP</title>
      <link>magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&amp;dn=BigBuckBunny</link>
      <size>8000000000</size>
      <enclosure url="magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&amp;dn=BigBuckBunny" length="8000000000" type="application/x-bittorrent"/>
      <torznab:attr name="infohash" value="0123456789abcdef0123456789abcdef01234567"/>
      <torznab:attr name="seeders" value="42"/>
    </item>
  </channel>
</rss>`))
		case "tvsearch":
			if r.URL.Query().Get("imdbid") != "0000002" || r.URL.Query().Get("season") != "1" || r.URL.Query().Get("ep") != "2" {
				t.Fatalf("unexpected tvsearch query: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>Sintel.Sample.S01E02.1080p.BluRay.mkv</title>
      <link>https://example-resolver.local/playback/abc123</link>
      <size>4500000000</size>
      <enclosure url="https://example-resolver.local/playback/abc123" length="4500000000" type="video/x-matroska"/>
    </item>
  </channel>
</rss>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bridge := NewStremnabBridge(BridgeConfig{
		StremnabURL:    NormalizeServerURL(srv.URL + "/api"),
		StremnabAPIKey: "test-key",
		EnableHTTP:     true,
		EnableTorrents: true,
		DataDir:        t.TempDir(),
	}, srv.Client())

	// 1. Caps check
	capsAns := bridge.HandleFeedCall(context.Background(), FeedCall{Method: "GET", Path: "/api", Query: "t=caps"})
	if capsAns.Status != http.StatusOK || !strings.Contains(string(capsAns.Body), "<movie-search") {
		t.Fatalf("unexpected caps answer: %d %s", capsAns.Status, capsAns.Body)
	}

	// 2. Movie search
	movieAns := bridge.HandleFeedCall(context.Background(), FeedCall{Method: "GET", Path: "/api", Query: "t=movie&imdbid=tt0000001"})
	if movieAns.Status != http.StatusOK {
		t.Fatalf("movie status = %d", movieAns.Status)
	}
	var rss torznabRSSDoc
	if err := xml.Unmarshal(movieAns.Body, &rss); err != nil {
		t.Fatalf("unmarshal rss: %v\n%s", err, movieAns.Body)
	}
	if len(rss.Channel.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(rss.Channel.Items))
	}

	httpItem := rss.Channel.Items[0]
	if httpItem.Enclosure.Type != "application/x-stremio-http" || !strings.HasPrefix(httpItem.Link, "plugin://stremnab/get?id=") {
		t.Fatalf("unexpected http enclosure/link: %+v", httpItem)
	}

	// Verify /get returns StreamPayload JSON with MediaType="movie"
	u, err := url.Parse(httpItem.Link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	getAns := bridge.HandleFeedCall(context.Background(), FeedCall{Method: "GET", Path: "/get", Query: u.RawQuery})
	if getAns.Status != http.StatusOK {
		t.Fatalf("/get status = %d: %s", getAns.Status, getAns.Body)
	}
	var sp StreamPayload
	if err := json.Unmarshal(getAns.Body, &sp); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if sp.MediaType != "movie" || !strings.Contains(sp.URL, "/resolve/stream/") {
		t.Fatalf("unexpected StreamPayload: %+v", sp)
	}

	btItem := rss.Channel.Items[1]
	if btItem.Enclosure.Type != "application/x-bittorrent" || !strings.HasPrefix(btItem.Link, "magnet:?xt=urn:btih:") {
		t.Fatalf("unexpected torrent item: %+v", btItem)
	}

	// 3. Episode search
	tvAns := bridge.HandleFeedCall(context.Background(), FeedCall{Method: "GET", Path: "/api", Query: "t=tvsearch&imdbid=tt0000002&season=1&ep=2"})
	if tvAns.Status != http.StatusOK || !strings.Contains(string(tvAns.Body), "Sintel.Sample.S01E02.1080p.BluRay.mkv") {
		t.Fatalf("unexpected tv answer: %d %s", tvAns.Status, tvAns.Body)
	}
}

func TestStremnabBridgePreservesTorznabAttrsAndQueries(t *testing.T) {
	var seenQueries []url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenQueries = append(seenQueries, r.URL.Query())
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>Koffee.With.Karan.(2026).S09E01.1080p.WEB-DL.H.264.AAC.2.0-DUS [MediaFusion | Midnight]</title>
      <link>magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&amp;dn=Koffee</link>
      <size>1647097279</size>
      <enclosure url="magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&amp;dn=Koffee" length="1647097279" type="application/x-bittorrent"/>
      <torznab:attr name="imdbid" value="0445883"/>
      <torznab:attr name="imdb" value="0445883"/>
      <torznab:attr name="season" value="9"/>
      <torznab:attr name="episode" value="1"/>
      <torznab:attr name="category" value="5000"/>
      <torznab:attr name="category" value="5040"/>
      <torznab:attr name="seeders" value="1"/>
      <torznab:attr name="size" value="1647097279"/>
    </item>
    <item>
      <title>Koffee.With.Karan.(2026).S09E01.1080p.Direct [Debrid]</title>
      <link>https://debrid.example.local/stream/abc</link>
      <size></size>
      <enclosure url="https://debrid.example.local/stream/abc" length="" type="video/x-matroska"/>
      <torznab:attr name="imdbid" value="0445883"/>
      <torznab:attr name="season" value="9"/>
      <torznab:attr name="episode" value="1"/>
      <torznab:attr name="category" value="5040"/>
      <torznab:attr name="seeders" value="100"/>
      <torznab:attr name="size" value="1647097279"/>
    </item>
  </channel>
</rss>`))
	}))
	defer srv.Close()

	bridge := NewStremnabBridge(BridgeConfig{
		StremnabURL:    NormalizeServerURL(srv.URL),
		EnableHTTP:     true,
		EnableTorrents: true,
		DataDir:        t.TempDir(),
	}, srv.Client())

	// Episode search with cat
	ans := bridge.HandleFeedCall(context.Background(), FeedCall{
		Method: "GET",
		Path:   "/api",
		Query:  "t=tvsearch&imdbid=tt0445883&season=9&ep=1&cat=5000,5040",
	})
	if ans.Status != http.StatusOK {
		t.Fatalf("tvsearch status = %d: %s", ans.Status, ans.Body)
	}
	var rss torznabRSSInDoc
	if err := xml.Unmarshal(ans.Body, &rss); err != nil {
		t.Fatalf("unmarshal rss: %v\n%s", err, ans.Body)
	}
	if len(rss.Items) != 2 {
		t.Fatalf("expected 2 items, got %d\n%s", len(rss.Items), ans.Body)
	}

	hasAttr := func(attrs []struct {
		Name  string `xml:"name,attr"`
		Value string `xml:"value,attr"`
	}, name, val string) bool {
		for _, a := range attrs {
			if a.Name == name && a.Value == val {
				return true
			}
		}
		return false
	}

	bt := rss.Items[0]
	for _, want := range [][2]string{
		{"imdbid", "0445883"},
		{"season", "9"},
		{"episode", "1"},
		{"category", "5000"},
		{"category", "5040"},
		{"seeders", "1"},
		{"size", "1647097279"},
		{"infohash", "0123456789abcdef0123456789abcdef01234567"},
	} {
		if !hasAttr(bt.Attrs, want[0], want[1]) {
			t.Fatalf("torrent item missing attr %s=%s; got %+v", want[0], want[1], bt.Attrs)
		}
	}

	httpItem := rss.Items[1]
	for _, want := range [][2]string{
		{"imdbid", "0445883"},
		{"season", "9"},
		{"episode", "1"},
		{"category", "5040"},
		{"seeders", "100"},
		{"size", "1647097279"},
	} {
		if !hasAttr(httpItem.Attrs, want[0], want[1]) {
			t.Fatalf("http item missing attr %s=%s; got %+v", want[0], want[1], httpItem.Attrs)
		}
	}

	// Season-pack search (no ep), tvdbid-only search, and general search with imdbid
	for _, q := range []string{
		"t=tvsearch&imdbid=tt0445883&season=9",
		"t=tvsearch&tvdbid=12345&season=9&ep=1",
		"t=search&imdbid=0445883&q=Koffee+With+Karan&cat=5000",
	} {
		res := bridge.HandleFeedCall(context.Background(), FeedCall{Method: "GET", Path: "/api", Query: q})
		if res.Status != http.StatusOK {
			t.Fatalf("query %q status = %d", q, res.Status)
		}
	}

	if len(seenQueries) != 4 {
		t.Fatalf("expected 4 upstream queries, got %d", len(seenQueries))
	}
	if seenQueries[0].Get("cat") != "5000,5040" || seenQueries[0].Get("imdbid") != "0445883" {
		t.Fatalf("unexpected query[0]: %v", seenQueries[0])
	}
	if seenQueries[1].Get("imdbid") != "0445883" || seenQueries[1].Get("season") != "9" || seenQueries[1].Get("ep") != "" {
		t.Fatalf("unexpected season-pack query[1]: %v", seenQueries[1])
	}
	if seenQueries[2].Get("tvdbid") != "12345" || seenQueries[2].Get("season") != "9" || seenQueries[2].Get("ep") != "1" {
		t.Fatalf("unexpected tvdbid query[2]: %v", seenQueries[2])
	}
	if seenQueries[3].Get("imdbid") != "0445883" || seenQueries[3].Get("q") != "Koffee With Karan" || seenQueries[3].Get("cat") != "5000" {
		t.Fatalf("unexpected general search query[3]: %v", seenQueries[3])
	}
}

func TestStremnabBridgeMagnetLinkOnlyAndDefaultSeeders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>Show.S01E01.1080p.WEB-DL-GRP</title>
      <link>magnet:?xt=urn:btih:fedcba9876543210fedcba9876543210fedcba98&amp;dn=Show</link>
      <torznab:attr name="imdbid" value="0445883"/>
      <torznab:attr name="size" value="123456789"/>
    </item>
    <item>
      <title>Show.S01E02.1080p.WEB-DL-GRP</title>
      <link>magnet:?xt=urn:btih:1111111111111111111111111111111111111111&amp;dn=Show2</link>
      <torznab:attr name="seeders" value="0"/>
    </item>
  </channel>
</rss>`))
	}))
	defer srv.Close()

	bridge := NewStremnabBridge(BridgeConfig{
		StremnabURL:    NormalizeServerURL(srv.URL),
		EnableHTTP:     true,
		EnableTorrents: true,
		DataDir:        t.TempDir(),
	}, srv.Client())

	ans := bridge.HandleFeedCall(context.Background(), FeedCall{
		Method: "GET",
		Path:   "/api",
		Query:  "t=search&q=Show",
	})
	if ans.Status != http.StatusOK {
		t.Fatalf("status = %d: %s", ans.Status, ans.Body)
	}

	var rss torznabRSSInDoc
	if err := xml.Unmarshal(ans.Body, &rss); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, ans.Body)
	}
	if len(rss.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(rss.Items))
	}

	for i, it := range rss.Items {
		if it.Enclosure.Type != "application/x-bittorrent" || !strings.HasPrefix(it.Enclosure.URL, "magnet:") {
			t.Fatalf("item[%d] expected torrent enclosure, got %+v", i, it.Enclosure)
		}
		var gotSeeders string
		for _, a := range it.Attrs {
			if a.Name == "seeders" {
				gotSeeders = a.Value
			}
		}
		if gotSeeders != "1" {
			t.Fatalf("item[%d] expected default seeders=1, got %q", i, gotSeeders)
		}
	}
}

func TestStremnabBridgeTorrentOnlyManifestAndDotTorrentFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>Movie.2024.1080p.BluRay.x264-GRP</title>
      <link>magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&amp;dn=Movie</link>
      <enclosure url="magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&amp;dn=Movie" length="5000000000" type="application/x-bittorrent"/>
      <torznab:attr name="infohash" value="AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"/>
      <torznab:attr name="seeders" value="15"/>
      <torznab:attr name="category" value="2040"/>
    </item>
    <item>
      <title>Movie.2024.720p.WEB-DL.torrent</title>
      <link>https://tracker.example.local/download/12345.torrent</link>
      <enclosure url="https://tracker.example.local/download/12345.torrent" length="2000000000" type="application/x-bittorrent"/>
      <torznab:attr name="category" value="2000"/>
    </item>
    <item>
      <title>Movie.2024.HashOnly</title>
      <torznab:attr name="infohash" value="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"/>
      <torznab:attr name="seeders" value="0"/>
    </item>
  </channel>
</rss>`))
	}))
	defer srv.Close()

	bridge := NewStremnabBridge(BridgeConfig{
		StremnabURL:    NormalizeServerURL(srv.URL),
		EnableHTTP:     true,
		EnableTorrents: true,
		DataDir:        t.TempDir(),
	}, srv.Client())

	ans := bridge.HandleFeedCall(context.Background(), FeedCall{
		Method: "GET",
		Path:   "/api",
		Query:  "t=movie&imdbid=tt1234567",
	})
	if ans.Status != http.StatusOK {
		t.Fatalf("status = %d: %s", ans.Status, ans.Body)
	}

	var rss torznabRSSInDoc
	if err := xml.Unmarshal(ans.Body, &rss); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, ans.Body)
	}
	if len(rss.Items) != 3 {
		t.Fatalf("expected 3 torrent items, got %d\n%s", len(rss.Items), ans.Body)
	}

	attrMap := func(attrs []struct {
		Name  string `xml:"name,attr"`
		Value string `xml:"value,attr"`
	}) map[string]string {
		m := make(map[string]string, len(attrs))
		for _, a := range attrs {
			m[a.Name] = a.Value
		}
		return m
	}

	// 1. Magnet link item
	m0 := attrMap(rss.Items[0].Attrs)
	if rss.Items[0].Link == "" || rss.Items[0].Enclosure.URL == "" || rss.Items[0].Enclosure.Type != "application/x-bittorrent" {
		t.Fatalf("item[0] bad link/enclosure: %+v", rss.Items[0])
	}
	if m0["infohash"] != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" || m0["seeders"] != "15" {
		t.Fatalf("item[0] unexpected attrs: %+v", m0)
	}

	// 2. .torrent HTTP URL fallback
	m1 := attrMap(rss.Items[1].Attrs)
	if rss.Items[1].Link != "https://tracker.example.local/download/12345.torrent" ||
		rss.Items[1].Enclosure.URL != "https://tracker.example.local/download/12345.torrent" ||
		rss.Items[1].Enclosure.Type != "application/x-bittorrent" {
		t.Fatalf("item[1] bad .torrent link/enclosure: %+v", rss.Items[1])
	}
	if m1["seeders"] != "1" {
		t.Fatalf("item[1] expected default seeders=1, got %q", m1["seeders"])
	}

	// 3. InfoHash-only synthesized magnet
	m2 := attrMap(rss.Items[2].Attrs)
	if !strings.HasPrefix(rss.Items[2].Link, "magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb") ||
		rss.Items[2].Enclosure.URL != rss.Items[2].Link {
		t.Fatalf("item[2] expected synthesized magnet, got link=%q enc=%+v", rss.Items[2].Link, rss.Items[2].Enclosure)
	}
	if m2["infohash"] != "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" || m2["seeders"] != "1" {
		t.Fatalf("item[2] unexpected attrs: %+v", m2)
	}
}

func TestStremnabBridgeMixedHTTPAndMagnetStrictClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Stremnab</title>
    <item>
      <title>HTTP.MKV.With.Torrent.In.Host</title>
      <link>https://torrentio-debrid.example.local/resolve/stream/KEY/video.mkv</link>
      <enclosure url="https://torrentio-debrid.example.local/resolve/stream/KEY/video.mkv" length="4000000000" type="application/x-bittorrent"/>
      <torznab:attr name="infohash" value="cccccccccccccccccccccccccccccccccccccccc"/>
    </item>
    <item>
      <title>HTTP.MP4.Stream</title>
      <link>https://debrid.example.local/play/movie.mp4</link>
      <enclosure url="https://debrid.example.local/play/movie.mp4" length="2000000000" type="video/mp4"/>
    </item>
    <item>
      <title>HTTP.HLS.Stream</title>
      <link>https://cdn.example.local/hls/master.m3u8</link>
      <enclosure url="https://cdn.example.local/hls/master.m3u8" length="1000000000" type="application/vnd.apple.mpegurl"/>
    </item>
    <item>
      <title>DotTorrent.With.MagnetFallback</title>
      <link>https://tracker.example.local/dl/release.torrent</link>
      <enclosure url="https://tracker.example.local/dl/release.torrent" length="3000000000" type="application/x-bittorrent"/>
      <torznab:attr name="infohash" value="dddddddddddddddddddddddddddddddddddddddd"/>
    </item>
    <item>
      <title>Direct.Magnet.Release</title>
      <link>magnet:?xt=urn:btih:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee&amp;dn=Direct</link>
      <enclosure url="magnet:?xt=urn:btih:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee&amp;dn=Direct" length="5000000000" type="application/x-bittorrent"/>
    </item>
  </channel>
</rss>`))
	}))
	defer srv.Close()

	bridge := NewStremnabBridge(BridgeConfig{
		StremnabURL:    NormalizeServerURL(srv.URL),
		EnableHTTP:     true,
		EnableTorrents: true,
		DataDir:        t.TempDir(),
	}, srv.Client())

	ans := bridge.HandleFeedCall(context.Background(), FeedCall{
		Method: "GET",
		Path:   "/api",
		Query:  "t=movie&imdbid=tt7654321",
	})
	if ans.Status != http.StatusOK {
		t.Fatalf("status = %d: %s", ans.Status, ans.Body)
	}

	var rss torznabRSSInDoc
	if err := xml.Unmarshal(ans.Body, &rss); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, ans.Body)
	}
	if len(rss.Items) != 5 {
		t.Fatalf("expected 5 items, got %d", len(rss.Items))
	}

	// First 3 items are HTTP streams and must NEVER get application/x-bittorrent
	for i := 0; i < 3; i++ {
		it := rss.Items[i]
		if it.Enclosure.Type != "application/x-stremio-http" || !strings.HasPrefix(it.Link, "plugin://stremnab/get?id=") {
			t.Fatalf("http item[%d] (%s) misclassified: link=%q enc=%+v", i, it.Title, it.Link, it.Enclosure)
		}
	}

	// Items 3 and 4 are torrents; item 3 must prefer synthesized magnet over .torrent URL
	for i := 3; i < 5; i++ {
		it := rss.Items[i]
		if it.Enclosure.Type != "application/x-bittorrent" || !strings.HasPrefix(it.Link, "magnet:?xt=urn:btih:") || it.Enclosure.URL != it.Link {
			t.Fatalf("torrent item[%d] (%s) expected magnet link/enclosure, got link=%q enc=%+v", i, it.Title, it.Link, it.Enclosure)
		}
	}

	// Verify downloader rejects magnet and .torrent links cleanly
	dm, err := NewDownloadManager(FolderConfig{Downloads: t.TempDir()}, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(0)

	for _, bad := range []AddJob{
		{Magnet: "magnet:?xt=urn:btih:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"},
		{File: []byte(`{"url":"https://tracker.example.local/dl/release.torrent"}`)},
	} {
		_, err := dm.Add(context.Background(), bad)
		if err == nil || !strings.Contains(err.Error(), "magnet/torrent links must be handled by a torrent downloader") {
			t.Fatalf("expected magnet/torrent rejection error for %+v, got: %v", bad, err)
		}
	}
}

func TestDownloadManagerMultiHopRedirectsAndDedup(t *testing.T) {
	var fullDownloads int32
	payloadBytes := []byte("0123456789abcdef0123456789abcdef")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") == "" || r.Header.Get("Accept") == "" {
			t.Errorf("missing User-Agent or Accept on %s %s", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/start":
			http.Redirect(w, r, "/hop1", http.StatusFound) // 302
		case "/hop1":
			http.Redirect(w, r, "/final/Video.2026.1080p.mkv", http.StatusTemporaryRedirect) // 307
		case "/final/Video.2026.1080p.mkv":
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusMethodNotAllowed) // force Range GET fallback
				return
			}
			if r.Header.Get("Range") == "bytes=0-0" {
				w.Header().Set("Content-Type", "video/x-matroska")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payloadBytes[:1])
				return
			}
			atomic.AddInt32(&fullDownloads, 1)
			time.Sleep(40 * time.Millisecond)
			w.Header().Set("Content-Type", "video/x-matroska")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payloadBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dlDir := t.TempDir()
	dm, err := NewDownloadManager(FolderConfig{Downloads: dlDir}, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(time.Second)

	rawPayload, _ := json.Marshal(StreamPayload{
		ID:    "stream-dedup-1",
		URL:   srv.URL + "/start",
		Title: "Video.2026.1080p.mkv",
		Size:  int64(len(payloadBytes)),
	})

	const callers = 5
	ids := make([]string, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id, err := dm.Add(context.Background(), AddJob{
				Name: "Video.2026.1080p.mkv",
				File: rawPayload,
			})
			if err != nil {
				t.Errorf("Add[%d] error: %v", idx, err)
				return
			}
			ids[idx] = id
		}(i)
	}
	wg.Wait()

	for i := 1; i < callers; i++ {
		if ids[i] != ids[0] || ids[0] == "" {
			t.Fatalf("expected all concurrent Adds to return same job ID, got %v", ids)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		job, ok := dm.Get(ids[0])
		if ok && job.State == "finished" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	job, ok := dm.Get(ids[0])
	if !ok || job.State != "finished" {
		t.Fatalf("expected finished job, got %+v (ok=%v)", job, ok)
	}
	if got := atomic.LoadInt32(&fullDownloads); got != 1 {
		t.Fatalf("expected exactly 1 full download, got %d", got)
	}
}

func TestDownloadManagerRejectsHTMLBeforeCreatingFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<html><body>Error page</body></html>"))
	}))
	defer srv.Close()

	dlDir := t.TempDir()
	dm, err := NewDownloadManager(FolderConfig{Downloads: dlDir}, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(time.Second)

	rawPayload, _ := json.Marshal(StreamPayload{
		ID:    "stream-html-1",
		URL:   srv.URL + "/broken",
		Title: "Broken.Stream.mkv",
	})
	id, err := dm.Add(context.Background(), AddJob{Name: "Broken.Stream.mkv", File: rawPayload})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		job, ok := dm.Get(id)
		if ok && job.State == "failed" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, _ := dm.Get(id)
	if job.State != "failed" || !strings.Contains(job.Detail, "HTML") {
		t.Fatalf("expected HTML rejection error, got %+v", job)
	}
	entries, err := os.ReadDir(dlDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no files created in download dir, found %d", len(entries))
	}
}

func TestStripReleaseSitePrefix(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"(Movies4u.Foo).Koffee.With.Karan.S09E02.720p.mkv", "Koffee.With.Karan.S09E02.720p.mkv"},
		{"Movies4u.Foo.Koffee.With.Karan.S09E02.720p.mkv", "Koffee.With.Karan.S09E02.720p.mkv"},
		{"Mr.Robot.S01E01.1080p.mkv", "Mr.Robot.S01E01.1080p.mkv"},
	}
	for _, tc := range cases {
		if got := stripReleaseSitePrefix(tc.in); got != tc.want {
			t.Fatalf("stripReleaseSitePrefix(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestDownloadManagerCleanupStaging(t *testing.T) {
	dlDir := t.TempDir()
	dm, err := NewDownloadManager(FolderConfig{Downloads: dlDir}, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewDownloadManager: %v", err)
	}
	defer dm.Shutdown(0)

	staged := dlDir + string(os.PathSeparator) + "Finished.Episode.mkv"
	if err := os.WriteFile(staged, []byte("video"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	dm.mu.Lock()
	dm.jobs["done-1"] = &jobRecord{
		Job: DownloadJob{
			ID:          "done-1",
			Name:        "Finished.Episode.mkv",
			ContentPath: staged,
			State:       "finished",
			DoneAt:      time.Now().Add(-45 * time.Minute).Unix(),
		},
	}
	dm.mu.Unlock()

	// Disabled: file must remain
	dm.SetCleanupStaging(false, 10*time.Minute)
	if n := dm.CleanupFinishedStaging(time.Now()); n != 0 {
		t.Fatalf("expected 0 removed when disabled, got %d", n)
	}
	if _, err := os.Stat(staged); err != nil {
		t.Fatalf("expected staged file to remain when disabled: %v", err)
	}

	// Enabled with 60m delay: 45m old file must remain
	dm.SetCleanupStaging(true, 60*time.Minute)
	if n := dm.CleanupFinishedStaging(time.Now()); n != 0 {
		t.Fatalf("expected 0 removed before 60m delay, got %d", n)
	}

	// Enabled with default 10m delay: 45m old file is removed
	dm.SetCleanupStaging(true, 10*time.Minute)
	if n := dm.CleanupFinishedStaging(time.Now()); n != 1 {
		t.Fatalf("expected 1 removed when enabled, got %d", n)
	}
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("expected staged file to be removed, stat err=%v", err)
	}
}
