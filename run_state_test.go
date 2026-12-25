package drip

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------- names

func TestContentDispositionFilename(t *testing.T) {

	cases := []struct {
		header string
		want   string
	}{
		{`attachment; filename="x.zip"`, "x.zip"},
		{"attachment; filename=x.zip", "x.zip"},
		{`attachment; filename="a\"b.zip"`, `a"b.zip`},
		{"attachment; filename*=UTF-8''caf%C3%A9%20menu.zip", "café menu.zip"},
		{"attachment; filename=plain.zip; filename*=UTF-8''ext%2Ezip", "ext.zip"},
		{"attachment; filename=plain.zip; filename*=ISO-8859-1''x.zip", "plain.zip"},
		{"attachment; filename=plain.zip; filename*=UTF-8''%2e%2e", ""},
		{"attachment; filename*=UTF-8''%2e%2e", ""},
		{"attachment; filename=..", ""},
		{"", ""},
		{"attachment", ""},
		{"attachment; garbage; filename=ok.zip", ""},
		{"attachment; filename*=UTF-8", ""},
	}

	for _, tc := range cases {

		h := http.Header{}

		if tc.header != "" {
			h.Set("Content-Disposition", tc.header)
		}

		if got := contentDispositionFilename(h); got != tc.want {
			t.Errorf("contentDispositionFilename(%q) = %q, want %q", tc.header, got, tc.want)
		}
	}
}

func TestSuggestedName(t *testing.T) {

	// urlPath mirrors *url.URL.Path: percent-decoded, no query string.
	cases := []struct {
		cd      string
		urlPath string
		want    string
	}{
		{"", "/downloads/file.zip", "file.zip"},
		{"", "/downloads/", ""},
		{"", "/", ""},
		{"", "/..", ""},
		{"", "/a/./b", "b"},
		{`attachment; filename="cd.zip"`, "/url.zip", "cd.zip"},
		{"", "/a/b/", ""},
	}

	for _, tc := range cases {

		h := http.Header{}

		if tc.cd != "" {
			h.Set("Content-Disposition", tc.cd)
		}

		u, err := url.Parse("http://example.com" + tc.urlPath)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.urlPath, err)
		}

		if got := suggestedName(h, u); got != tc.want {
			t.Errorf("suggestedName(cd=%q, path=%q) = %q, want %q", tc.cd, tc.urlPath, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------- content-range

func TestContentRangeTotal(t *testing.T) {

	cases := []struct {
		header string
		want   int64
		ok     bool
	}{
		{"bytes 0-0/12345", 12345, true},
		{"bytes */0", 0, true},
		{"bytes */99", 99, true},
		{"bytes 0-0/*", 0, false},
		{"bytes garbage", 0, false},
		{"items 0-0/5", 0, false},
		{"", 0, false},
		{"bytes -5/10", 0, false},
	}

	for _, tc := range cases {

		got, ok := contentRangeTotal(tc.header)

		if got != tc.want || ok != tc.ok {
			t.Errorf("contentRangeTotal(%q) = (%d, %v), want (%d, %v)", tc.header, got, ok, tc.want, tc.ok)
		}
	}
}

func TestContentRangeStart(t *testing.T) {

	cases := []struct {
		header string
		want   int64
		ok     bool
	}{
		{"bytes 4096-9999/10000", 4096, true},
		{"bytes 0-0/1", 0, true},
		{"bytes */0", 0, false},
		{"bytes garbage", 0, false},
		{"", 0, false},
	}

	for _, tc := range cases {

		got, ok := contentRangeStart(tc.header)

		if got != tc.want || ok != tc.ok {
			t.Errorf("contentRangeStart(%q) = (%d, %v), want (%d, %v)", tc.header, got, ok, tc.want, tc.ok)
		}
	}
}

// ---------------------------------------------------------------- freshness

var testTime = time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

func TestCallerCheck(t *testing.T) {

	cases := []struct {
		name        string
		reqEtag     string
		reqLM       time.Time
		srvEtag     string
		srvLM       time.Time
		wantApplies bool
		wantPasses  bool
	}{
		{"no pairs", "", time.Time{}, "", time.Time{}, false, false},
		{"etag pair passes", `"v1"`, time.Time{}, `"v1"`, time.Time{}, true, true},
		{"etag pair fails", `"v1"`, time.Time{}, `"v2"`, time.Time{}, true, false},
		{"one side missing", `"v1"`, time.Time{}, "", time.Time{}, false, false},
		{"lm pair passes", "", testTime, "", testTime, true, true},
		{"lm pair fails", "", testTime, "", testTime.Add(time.Hour), true, false},
		{"both pairs one fails", `"v1"`, testTime, `"v2"`, testTime, true, false},
		{"sub-second ignored", "", testTime.Add(500 * time.Millisecond), "", testTime, true, true},
	}

	for _, tc := range cases {

		applies, passes := callerCheck(tc.reqEtag, tc.reqLM, tc.srvEtag, tc.srvLM)

		if applies != tc.wantApplies || passes != tc.wantPasses {
			t.Errorf("%s: callerCheck = (%v, %v), want (%v, %v)", tc.name, applies, passes, tc.wantApplies, tc.wantPasses)
		}
	}
}

func TestFinalClassify(t *testing.T) {

	cases := []struct {
		name      string
		reqEtag   string
		reqLM     time.Time
		resp      *DownloadResponse
		finalSize int64
		finalMtm  time.Time
		want      finalState
	}{
		{"no checks", "", time.Time{}, &DownloadResponse{Size: -1}, 10, testTime, finalUnverifiable},
		{"size-only match", "", time.Time{}, &DownloadResponse{Size: 10}, 10, testTime, finalUnverifiable},
		{"C and S pass", `"v1"`, time.Time{}, &DownloadResponse{Size: 10, Etag: `"v1"`}, 10, testTime, finalUpToDate},
		{"C fails", `"v1"`, time.Time{}, &DownloadResponse{Size: 10, Etag: `"v2"`}, 10, testTime, finalStale},
		{"D passes", "", time.Time{}, &DownloadResponse{Size: -1, LastModified: testTime}, 10, testTime, finalUpToDate},
		{"C passes D not evaluated", `"v1"`, time.Time{}, &DownloadResponse{Size: -1, Etag: `"v1"`, LastModified: testTime.Add(time.Hour)}, 10, testTime, finalUpToDate},
		{"S fails", "", time.Time{}, &DownloadResponse{Size: 10}, 9, testTime, finalStale},
		{"C passes S fails", `"v1"`, time.Time{}, &DownloadResponse{Size: 10, Etag: `"v1"`}, 9, testTime, finalStale},
		{"D fails", "", time.Time{}, &DownloadResponse{Size: -1, LastModified: testTime.Add(time.Hour)}, 10, testTime, finalStale},
		{"D passes S fails", "", time.Time{}, &DownloadResponse{Size: 10, LastModified: testTime}, 9, testTime, finalStale},
	}

	for _, tc := range cases {

		got := finalClassify(tc.reqEtag, tc.reqLM, tc.resp, tc.finalSize, tc.finalMtm)

		if got != tc.want {
			t.Errorf("%s: finalClassify = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestPartialResumable(t *testing.T) {

	resp := &DownloadResponse{Size: 100, rangeSupported: true, Etag: `"v1"`, LastModified: testTime}

	cases := []struct {
		name string
		etag string
		lm   time.Time
		resp *DownloadResponse
		size int64
		want bool
	}{
		{"no caller validator", "", time.Time{}, resp, 40, false},
		{"caller validator pairs", `"v1"`, time.Time{}, resp, 40, true},
		{"C fails", `"v1"`, time.Time{}, &DownloadResponse{Size: 100, rangeSupported: true, Etag: `"v2"`}, 40, false},
		{"no range support", `"v1"`, time.Time{}, &DownloadResponse{Size: 100, Etag: `"v1"`}, 40, false},
		{"unknown size", `"v1"`, time.Time{}, &DownloadResponse{Size: -1, rangeSupported: true, Etag: `"v1"`}, 40, false},
		{"oversized partial", `"v1"`, time.Time{}, &DownloadResponse{Size: 30, rangeSupported: true, Etag: `"v1"`}, 40, false},
	}

	for _, tc := range cases {

		got := partialResumable(tc.etag, tc.lm, tc.resp, tc.size)

		if got != tc.want {
			t.Errorf("%s: partialResumable = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestDecide(t *testing.T) {

	full := &DownloadResponse{Size: 100, rangeSupported: true, Etag: `"v1"`, LastModified: testTime}

	cases := []struct {
		name       string
		req        DownloadRequest
		resp       *DownloadResponse
		final      int64 // final file size; -1 = no final file
		temp       int64 // partial file size; -1 = no partial file
		wantAction action
		wantOffset int64
	}{
		{"force wins", DownloadRequest{Force: true}, full, 100, 40, actionFresh, 0},
		{"up to date", DownloadRequest{Etag: `"v1"`}, &DownloadResponse{Size: 100, Etag: `"v1"`}, 100, -1, actionUpToDate, 100},
		{"resumable partial ignores stale final", DownloadRequest{Etag: `"v1"`}, full, 50, 40, actionResume, 40},
		{"no validator not resumable", DownloadRequest{}, full, -1, 40, actionFresh, 0},
		{"unverifiable final", DownloadRequest{}, &DownloadResponse{Size: -1}, 100, -1, actionExistsUnverified, 100},
		{"stale final no partial", DownloadRequest{Etag: `"v1"`}, &DownloadResponse{Size: 100, Etag: `"v2"`}, 100, -1, actionFresh, 0},
		{"nothing local", DownloadRequest{}, &DownloadResponse{Size: -1}, -1, -1, actionFresh, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			dir := t.TempDir()

			if tc.final >= 0 {
				if err := os.WriteFile(filepath.Join(dir, "f"), make([]byte, tc.final), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			if tc.temp >= 0 {
				if err := os.WriteFile(filepath.Join(dir, "f"+partialExt), make([]byte, tc.temp), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			req := tc.req

			s := &runState{req: &req, resp: tc.resp, dir: dir, suggested: "f"}

			gotAction, gotOffset, err := s.decide()
			if err != nil {
				t.Fatalf("decide error = %v", err)
			}

			if gotAction != tc.wantAction || gotOffset != tc.wantOffset {
				t.Errorf("decide = (%v, %d), want (%v, %d)", gotAction, gotOffset, tc.wantAction, tc.wantOffset)
			}
		})
	}
}

func TestDecideSizeOnlyValidation(t *testing.T) {

	cases := []struct {
		name       string
		resp       *DownloadResponse
		final      int64
		wantAction action
		wantOffset int64
	}{
		{"size match without validators", &DownloadResponse{Size: 100}, 100, actionUpToDate, 100},
		{"size match skips stale validators", &DownloadResponse{Size: 100, Etag: `"v2"`}, 100, actionUpToDate, 100},
		{"size mismatch is stale", &DownloadResponse{Size: 100}, 90, actionFresh, 0},
		{"unknown remote size never matches", &DownloadResponse{Size: -1}, 100, actionExistsUnverified, 100},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			dir := t.TempDir()

			if err := os.WriteFile(filepath.Join(dir, "f"), make([]byte, tc.final), 0o644); err != nil {
				t.Fatal(err)
			}

			req := DownloadRequest{}

			s := &runState{req: &req, resp: tc.resp, dir: dir, suggested: "f", sizeOnlyValidation: true}

			gotAction, gotOffset, err := s.decide()
			if err != nil {
				t.Fatalf("decide error = %v", err)
			}

			if gotAction != tc.wantAction || gotOffset != tc.wantOffset {
				t.Errorf("decide = (%v, %d), want (%v, %d)", gotAction, gotOffset, tc.wantAction, tc.wantOffset)
			}
		})
	}
}

func TestIfRangeValue(t *testing.T) {

	cases := []struct {
		name string
		etag string
		lm   time.Time
		resp *DownloadResponse
		want string
	}{
		{"etag", `"v1"`, time.Time{}, &DownloadResponse{Etag: `"v1"`}, `"v1"`},
		{"etag preferred over lm", `"v1"`, testTime, &DownloadResponse{Etag: `"v1"`, LastModified: testTime}, `"v1"`},
		{"last-modified", "", testTime, &DownloadResponse{LastModified: testTime}, testTime.UTC().Format(http.TimeFormat)},
		{"no server etag", `"v1"`, time.Time{}, &DownloadResponse{}, ""},
		{"nothing", "", time.Time{}, &DownloadResponse{}, ""},
	}

	for _, tc := range cases {

		got := ifRangeValue(tc.etag, tc.lm, tc.resp)

		if got != tc.want {
			t.Errorf("%s: ifRangeValue = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// ---------------------------------------------------------------- redirect hygiene

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHygieneRoundTripper(t *testing.T) {

	var mu sync.Mutex

	var got http.Header

	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		got = r.Header.Clone()
		mu.Unlock()

		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
	})

	rt := &hygieneRoundTripper{base: base}

	guard := &hygieneGuard{
		initialHost: "example.com",
		custom:      http.Header{"X-Token": []string{"secret"}},
	}

	ctx := context.WithValue(context.Background(), guardKey{}, guard)

	// Same host: caller header injected.
	r1, err := http.NewRequest(http.MethodGet, "http://example.com/a", nil)
	if err != nil {
		t.Fatal(err)
	}

	r1 = r1.WithContext(ctx)

	if _, err := rt.RoundTrip(r1); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	if got.Get("X-Token") != "secret" {
		t.Errorf("same-host hop missing X-Token: %v", got)
	}
	mu.Unlock()

	// Cross host: caller header stripped.
	r2, err := http.NewRequest(http.MethodGet, "http://other.com/a", nil)
	if err != nil {
		t.Fatal(err)
	}

	r2 = r2.WithContext(ctx)

	if _, err := rt.RoundTrip(r2); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	if got.Get("X-Token") != "" {
		t.Error("cross-host hop leaked X-Token")
	}
	mu.Unlock()

	// https-to-http downgrade refused.
	httpsGuard := &hygieneGuard{
		initialHost:  "example.com",
		initialHttps: true,
		custom:       http.Header{"X-Token": []string{"secret"}},
	}

	ctx2 := context.WithValue(context.Background(), guardKey{}, httpsGuard)

	r3, err := http.NewRequest(http.MethodGet, "http://example.com/a", nil)
	if err != nil {
		t.Fatal(err)
	}

	r3 = r3.WithContext(ctx2)

	if _, err := rt.RoundTrip(r3); err == nil {
		t.Error("downgrade not refused")
	} else if !strings.Contains(err.Error(), "downgrade") {
		t.Errorf("downgrade error = %v", err)
	}

	// No guard: passthrough.
	r4, err := http.NewRequest(http.MethodGet, "http://anything.com/a", nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := rt.RoundTrip(r4); err != nil {
		t.Errorf("passthrough: %v", err)
	}
}

// ---------------------------------------------------------------- fuzz

func FuzzContentDispositionFilename(f *testing.F) {

	for _, s := range []string{
		"",
		"attachment",
		`attachment; filename="x.zip"`,
		"attachment; filename*=UTF-8''caf%C3%A9.zip",
		"attachment; filename=..; filename*=UTF-8''a%2Fb",
		"a; b=c=d",
		`attachment; filename="unterminated`,
		"attachment; filename*=UTF-8",
	} {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, s string) {

		got := contentDispositionFilename(http.Header{"Content-Disposition": []string{s}})

		if got != "" && !filepath.IsLocal(got) {
			t.Fatalf("contentDispositionFilename(%q) = %q", s, got)
		}
	})
}

func FuzzContentRange(f *testing.F) {

	for _, s := range []string{
		"", "bytes 0-0/12345", "bytes */0", "bytes garbage", "bytes 40-99/100",
		"bytes -1/-2/-3", "bytes 999999999999999999999999/1",
	} {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, s string) {

		if n, ok := contentRangeTotal(s); ok && n < 0 {
			t.Fatalf("contentRangeTotal(%q) = %d, want >= 0", s, n)
		}

		if n, ok := contentRangeStart(s); ok && n < 0 {
			t.Fatalf("contentRangeStart(%q) = %d, want >= 0", s, n)
		}
	})
}

func TestRunStateTotalBytes(t *testing.T) {

	cases := []struct {
		name string
		resp *DownloadResponse
		req  DownloadRequest
		want int64
	}{
		{"no response", nil, DownloadRequest{}, -1},
		{"known size", &DownloadResponse{Size: 100}, DownloadRequest{}, 100},
		{"unknown size with estimate", &DownloadResponse{Size: -1}, DownloadRequest{EstimatedSize: 50}, 50},
		{"unknown size without estimate", &DownloadResponse{Size: -1}, DownloadRequest{}, -1},
		{"zero estimate not used", &DownloadResponse{Size: -1}, DownloadRequest{EstimatedSize: 0}, -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			req := tc.req
			s := &runState{req: &req, resp: tc.resp}

			if got := s.totalBytes(); got != tc.want {
				t.Errorf("totalBytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestRunStateFileName(t *testing.T) {

	cases := []struct {
		name      string
		target    string
		suggested string
		want      string
	}{
		{"suggested only", "", "from-url", "from-url"},
		{"target wins", "explicit.bin", "from-url", "explicit.bin"},
		{"nothing found", "", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			req := DownloadRequest{TargetFilename: tc.target}
			s := &runState{req: &req, suggested: tc.suggested}

			if got := s.fileName(); got != tc.want {
				t.Errorf("fileName = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRunStatePaths(t *testing.T) {

	dir := t.TempDir()

	req := DownloadRequest{}
	s := &runState{req: &req, dir: dir, suggested: "f"}

	if got, want := s.finalPath(), filepath.Join(dir, "f"); got != want {
		t.Errorf("finalPath = %q, want %q", got, want)
	}

	if got, want := s.tempPath(), filepath.Join(dir, "f")+partialExt; got != want {
		t.Errorf("tempPath = %q, want %q", got, want)
	}
}

func TestRunStateBlockSize(t *testing.T) {

	req := DownloadRequest{BlockSize: 42}
	s := &runState{req: &req}

	if got := s.blockSize(); got != 42 {
		t.Errorf("blockSize = %d, want 42", got)
	}

	req2 := DownloadRequest{}
	s2 := &runState{req: &req2}

	if got := s2.blockSize(); got != defaultBlockSize {
		t.Errorf("blockSize = %d, want %d", got, defaultBlockSize)
	}
}
