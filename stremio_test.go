package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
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
