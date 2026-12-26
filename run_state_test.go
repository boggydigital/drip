package drip

import (
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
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
		{`attachment; filename="sub/x.zip"`, "x.zip"},
		{"attachment; filename=.", ""},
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
		{"", "/.", ""},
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

			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}

			defer root.Close()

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

			s := &runState{req: &req, resp: tc.resp, root: root, suggested: "f"}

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

			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}

			defer root.Close()

			if err := os.WriteFile(filepath.Join(dir, "f"), make([]byte, tc.final), 0o644); err != nil {
				t.Fatal(err)
			}

			req := DownloadRequest{}

			s := &runState{req: &req, resp: tc.resp, root: root, suggested: "f", sizeOnlyValidation: true}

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

func TestCheckRedirect(t *testing.T) {

	custom := http.Header{"X-Token": []string{"secret"}}

	newReq := func(url string) *http.Request {

		r, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}

		return r
	}

	// https-to-http downgrade is refused.
	err := checkRedirect(custom, nil)(newReq("http://example.com/a"), []*http.Request{newReq("https://example.com/")})

	if !errors.Is(err, ErrInsecureDowngrade) {
		t.Errorf("downgrade err = %v, want ErrInsecureDowngrade", err)
	}

	// Cross-host hop: net/http forwards the caller header; checkRedirect
	// strips it because the hop left the initial host.
	crossReq := newReq("http://other.com/a")

	crossReq.Header.Set("X-Token", "secret")

	if err := checkRedirect(custom, nil)(crossReq, []*http.Request{newReq("http://example.com/")}); err != nil {
		t.Fatalf("cross-host: %v", err)
	}

	if crossReq.Header.Get("X-Token") != "" {
		t.Error("cross-host hop leaked X-Token")
	}

	// Same-host hop: the caller header is kept and the redirect allowed.
	sameReq := newReq("http://example.com/b")

	sameReq.Header.Set("X-Token", "secret")

	if err := checkRedirect(custom, nil)(sameReq, []*http.Request{newReq("http://example.com/a")}); err != nil {
		t.Fatalf("same-host: %v", err)
	}

	if sameReq.Header.Get("X-Token") != "secret" {
		t.Errorf("same-host hop lost X-Token: %v", sameReq.Header)
	}

	// Ten-redirect cap applies when the caller supplied no policy.
	via := make([]*http.Request, 10)

	for i := range via {
		via[i] = newReq("http://example.com/")
	}

	if err := checkRedirect(custom, nil)(newReq("http://example.com/a"), via); err == nil || !strings.Contains(err.Error(), "10 redirects") {
		t.Errorf("cap err = %v, want 10-redirect error", err)
	}

	// The caller's own policy governs the count once hygiene passed.
	var called bool

	next := func(r *http.Request, v []*http.Request) error {
		called = true
		return errors.New("caller policy")
	}

	err = checkRedirect(custom, next)(newReq("http://example.com/b"), []*http.Request{newReq("http://example.com/a")})

	if !called {
		t.Error("caller next not called")
	}

	if err == nil || err.Error() != "caller policy" {
		t.Errorf("next err = %v, want caller policy", err)
	}

	// A caller policy that allows the redirect exempts it from the cap.
	if err := checkRedirect(custom, func(r *http.Request, v []*http.Request) error { return nil })(newReq("http://example.com/a"), via); err != nil {
		t.Errorf("caller policy at cap: %v, want nil", err)
	}
}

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

func TestRunStateSettle(t *testing.T) {

	// A download settles its size at probe time (known size, estimate
	// fallback, or unknown); the end-of-download guarantee marks a download
	// that never probed as unknown and leaves settled sizes untouched.
	cases := []struct {
		name     string
		resp     *DownloadResponse
		req      DownloadRequest
		probed   bool
		wantSize int64
	}{
		{"known size", &DownloadResponse{Size: 100}, DownloadRequest{}, true, 100},
		{"unknown size with estimate", &DownloadResponse{Size: -1}, DownloadRequest{EstimatedSize: 50}, true, 50},
		{"unknown size without estimate", &DownloadResponse{Size: -1}, DownloadRequest{}, true, sizeUnknown},
		{"never probed settles unknown", nil, DownloadRequest{}, false, sizeUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			req := tc.req
			s := &runState{req: &req, resp: tc.resp}
			s.size.Store(sizeUnsettled)

			if tc.probed {
				s.size.Store(s.totalBytes())
			}

			s.size.CompareAndSwap(sizeUnsettled, sizeUnknown)

			if got := s.size.Load(); got != tc.wantSize {
				t.Errorf("size = %d, want %d", got, tc.wantSize)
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
