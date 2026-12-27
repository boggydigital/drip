package drip

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------- helpers

// writeRecorder collects response-write errors so tests can assert on them
// instead of dropping them.
type writeRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (rec *writeRecorder) write(r *http.Request, w http.ResponseWriter, b []byte) {

	if _, err := w.Write(b); err != nil {
		if r.Context().Err() != nil {
			return // client gone; expected on cancellation or early break
		}

		rec.mu.Lock()
		rec.errs = append(rec.errs, err)
		rec.mu.Unlock()
	}
}

func (rec *writeRecorder) check(t *testing.T) {

	t.Helper()

	rec.mu.Lock()
	defer rec.mu.Unlock()

	for _, err := range rec.errs {
		t.Errorf("response write error: %v", err)
	}
}

// rangeHandler serves fixed content with optional range support, validators,
// a probe-416 mode, and a request hook.
type rangeHandler struct {
	writeRecorder
	mu        sync.Mutex
	content   []byte
	etag      string
	lastMod   time.Time
	noRange   bool
	probe416  bool
	onRequest func(r *http.Request)
}

func (h *rangeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {

	if h.onRequest != nil {
		h.onRequest(r)
	}

	h.mu.Lock()
	content, etag, lastMod, noRange, probe416 := h.content, h.etag, h.lastMod, h.noRange, h.probe416
	h.mu.Unlock()

	if !lastMod.IsZero() {
		w.Header().Set("Last-Modified", lastMod.UTC().Format(http.TimeFormat))
	}

	if etag != "" {
		w.Header().Set("ETag", etag)
	}

	rangeHdr := r.Header.Get("Range")

	if probe416 && rangeHdr == "bytes=0-0" {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(content)))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	start, hasRange := parseTestRange(rangeHdr)

	if !hasRange || noRange {
		h.serveFull(r, w, content)
		return
	}

	if start >= int64(len(content)) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(content)))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}

	if ir := r.Header.Get("If-Range"); ir != "" {
		matches := (etag != "" && ir == etag) ||
			(!lastMod.IsZero() && ir == lastMod.UTC().Format(http.TimeFormat))

		if !matches {
			h.serveFull(r, w, content)
			return
		}
	}

	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(content)-1, len(content)))
	w.Header().Set("Content-Length", strconv.Itoa(len(content)-int(start)))
	w.WriteHeader(http.StatusPartialContent)
	h.write(r, w, content[start:])
}

func (h *rangeHandler) serveFull(r *http.Request, w http.ResponseWriter, content []byte) {
	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	w.WriteHeader(http.StatusOK)
	h.write(r, w, content)
}

func parseTestRange(hdr string) (int64, bool) {
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, false
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	i := strings.Index(spec, "-")
	if i <= 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(spec[:i], 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// headerRecorder captures values from transfer requests (requests whose
// Range header is not the probe's).
type headerRecorder struct {
	mu      sync.Mutex
	count   int
	rng     string
	ifRange string
}

func (rec *headerRecorder) note(r *http.Request) {

	rh := r.Header.Get("Range")

	if rh == "" || rh == "bytes=0-0" {
		return
	}

	rec.mu.Lock()
	rec.count++
	rec.rng = rh
	rec.ifRange = r.Header.Get("If-Range")
	rec.mu.Unlock()
}

func (rec *headerRecorder) get() (int, string, string) {

	rec.mu.Lock()
	defer rec.mu.Unlock()

	return rec.count, rec.rng, rec.ifRange
}

func newTestServer(t *testing.T, h *rangeHandler) *httptest.Server {

	t.Helper()

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	return srv
}

// collect runs a single-download batch and returns its events. Timing-
// dependent batch-aggregate DetDownloading events are filtered out so
// sequence and index assertions stay deterministic.
func collect(t *testing.T, ctx context.Context, req DownloadRequest, opts ...DownloadOption) []DownloadEvent {

	t.Helper()

	var events []DownloadEvent

	for ev := range Download(ctx, []DownloadRequest{req}, opts...) {
		if ev.Type == DetDownloading {
			continue
		}

		events = append(events, ev)
	}

	return events
}

func statusNames(events []DownloadEvent) []DownloadEventType {

	names := make([]DownloadEventType, len(events))

	for i, ev := range events {
		names[i] = ev.Type
	}

	return names
}

// wantStatuses compares the per-download event statuses, ignoring the
// timing-dependent batch-aggregate DetDownloading events.
func wantStatuses(t *testing.T, events []DownloadEvent, want ...DownloadEventType) {

	t.Helper()

	var got []DownloadEventType

	for _, ev := range events {
		if ev.Type == DetDownloading {
			continue
		}

		got = append(got, ev.Type)
	}

	if len(got) != len(want) {
		t.Fatalf("got %d events %v, want %d %v", len(got), got, len(want), want)
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got statuses %v, want %v", got, want)
		}
	}
}

func isTerminal(s DownloadEventType) bool {
	switch s {
	case DetCompleted, DetValidFileExists, DetExistsUnverified, DetError:
		return true
	}
	return false
}

// ---------------------------------------------------------------- scenarios

func TestDownloadFresh(t *testing.T) {

	content := bytes.Repeat([]byte("x"), 1000)

	lastMod := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	h := &rangeHandler{content: content, etag: `"v1"`, lastMod: lastMod}

	h.onRequest = func(r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			if r.Header.Get("Accept-Encoding") != "identity" {
				t.Errorf("probe Accept-Encoding = %q, want identity", r.Header.Get("Accept-Encoding"))
			}
		}
	}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	// The request pointer is stable across the run.
	for _, ev := range events {
		if ev.Request != events[0].Request {
			t.Fatal("event Request pointer varies within a run")
		}
	}

	resolved := events[1]

	if resolved.Response == nil {
		t.Fatal("resolved event has no response")
	}

	resp := resolved.Response

	if resp.Etag != `"v1"` {
		t.Errorf("response etag = %q", resp.Etag)
	}

	if !resp.LastModified.Equal(lastMod) {
		t.Errorf("response last-modified = %v", resp.LastModified)
	}

	if resp.Url != srv.URL+"/data.bin" {
		t.Errorf("response url = %q", resp.Url)
	}

	if resolved.TotalBytes != 1000 {
		t.Errorf("total bytes = %d", resolved.TotalBytes)
	}

	finalPath := filepath.Join(dir, "data.bin")

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}

	if _, err := os.Stat(finalPath + partialExt); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("partial still exists: %v", err)
	}

	st, err := os.Stat(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !st.ModTime().Truncate(time.Second).Equal(lastMod) {
		t.Errorf("mtime = %v, want %v", st.ModTime(), lastMod)
	}
}

func TestDownloadUpToDate(t *testing.T) {

	content := []byte("hello world")

	h := &rangeHandler{content: content, etag: `"v1"`}

	var requests atomic.Int32

	h.onRequest = func(r *http.Request) { requests.Add(1) }

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	// A stale partial must be deleted.
	staleTemp := finalPath + partialExt

	if err := os.WriteFile(staleTemp, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetValidFileExists)

	if events[2].DownloadedBytes != int64(len(content)) {
		t.Errorf("uptodate downloaded = %d", events[2].DownloadedBytes)
	}

	if requests.Load() != 1 {
		t.Errorf("server saw %d requests, want 1 (probe only)", requests.Load())
	}

	if _, err := os.Stat(staleTemp); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale partial not deleted: %v", err)
	}
}

func TestDownloadUpToDateViaLastModified(t *testing.T) {

	content := []byte("hello world")

	lastMod := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	h := &rangeHandler{content: content, lastMod: lastMod} // no etag

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.Chtimes(finalPath, lastMod, lastMod); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetValidFileExists)
}

func TestDownloadSizeOnlyIsUnverified(t *testing.T) {

	content := []byte("hello world")

	h := &rangeHandler{content: content} // no validators

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	// Size alone is not evidence of identity (question #27).
	wantStatuses(t, events, DetResolving, DetResolved, DetExistsUnverified)
}

func TestDownloadStale(t *testing.T) {

	h := &rangeHandler{content: []byte("new content here"), etag: `"v2"`}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath, []byte("old content"), 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`, // caller's stale validator
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if string(data) != "new content here" {
		t.Errorf("content = %q", data)
	}
}

func TestDownloadForce(t *testing.T) {

	content := []byte("force me")

	h := &rangeHandler{content: content, etag: `"v1"`}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
		Force:     true,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)
}

func TestDownloadResume(t *testing.T) {

	content := bytes.Repeat([]byte("abcdefghij"), 10) // 100 bytes

	h := &rangeHandler{content: content, etag: `"v1"`}

	rec := &headerRecorder{}

	h.onRequest = rec.note

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath+partialExt, content[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetResuming, DetCompleted)

	if events[2].DownloadedBytes != 40 {
		t.Errorf("resuming downloaded = %d, want 40", events[2].DownloadedBytes)
	}

	count, rng, ifRange := rec.get()

	if count != 1 || rng != "bytes=40-" || ifRange != `"v1"` {
		t.Errorf("transfer sent count=%d range=%q if-range=%q", count, rng, ifRange)
	}

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("resumed content mismatch")
	}
}

func TestDownloadBadRange(t *testing.T) {

	content := bytes.Repeat([]byte("abcdefghij"), 10) // 100 bytes

	// The transfer GET carries Range: bytes=40-, but the server answers with
	// a 206 whose Content-Range start does not match the requested offset,
	// so the partial is unusable: the error must match ErrBadRange and the
	// partial must be removed.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Range", "bytes 0-0/100")
		w.WriteHeader(http.StatusPartialContent)
		w.Write(content[:1])
	}))

	t.Cleanup(srv.Close)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath+partialExt, content[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	var last DownloadEvent

	for ev := range Download(context.Background(), []DownloadRequest{{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
	}}) {
		if isTerminal(ev.Type) {
			last = ev
		}
	}

	if last.Type != DetError || last.Error == nil || !errors.Is(last.Error, ErrBadRange) {
		t.Fatalf("last = %+v", last)
	}

	if _, err := os.Stat(finalPath + partialExt); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("partial not deleted: %v", err)
	}
}

func TestDownloadResumeNoValidator(t *testing.T) {

	content := bytes.Repeat([]byte("z"), 100)

	h := &rangeHandler{content: content, etag: `"v1"`}

	rec := &headerRecorder{}

	h.onRequest = rec.note

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath+partialExt, content[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	// No caller validator: the partial is not resumable; restart from zero.
	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	if events[2].DownloadedBytes != 0 {
		t.Errorf("starting downloaded = %d, want 0", events[2].DownloadedBytes)
	}

	count, rng, _ := rec.get()

	if count != 0 || rng != "" {
		t.Errorf("transfer recorded count=%d range=%q", count, rng)
	}

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadResumeServerChanged(t *testing.T) {

	content := bytes.Repeat([]byte("q"), 100)

	h := &rangeHandler{content: content, etag: `"v1"`}

	rec := &headerRecorder{}

	h.onRequest = func(r *http.Request) {
		rec.note(r)

		// Simulate the file changing between probe and transfer: on the
		// transfer request, flip the server's Etag so the caller's
		// If-Range no longer matches.
		if rh := r.Header.Get("Range"); rh != "" && rh != "bytes=0-0" {
			h.mu.Lock()
			h.etag = `"v2"`
			h.mu.Unlock()
		}
	}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath+partialExt, content[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetResuming, DetRestarting, DetCompleted)

	restart := events[3]

	if restart.DownloadedBytes != 0 {
		t.Errorf("restarting downloaded = %d", restart.DownloadedBytes)
	}

	if restart.Response == nil || restart.Response.Etag != `"v2"` {
		t.Errorf("restarting response = %+v", restart.Response)
	}

	_, rng, ifRange := rec.get()

	if rng != "bytes=40-" || ifRange != `"v1"` {
		t.Errorf("transfer sent range=%q if-range=%q", rng, ifRange)
	}

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestProbeBodyReuse(t *testing.T) {

	// The server ignores the Range header and answers the probe with the
	// whole file: transfer must stream the probe body instead of issuing
	// a second request.
	content := bytes.Repeat([]byte("r"), 300)

	var requests atomic.Int64

	h := &rangeHandler{
		content: content,
		noRange: true,
		onRequest: func(r *http.Request) {
			requests.Add(1)
		},
	}

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	dir := t.TempDir()

	var events []DownloadEvent

	for ev := range Download(context.Background(), []DownloadRequest{
		{Url: srv.URL + "/data", TargetDir: dir},
	}) {
		events = append(events, ev)
	}

	if n := requests.Load(); n != 1 {
		t.Errorf("HTTP requests = %d, want 1 (probe body reused)", n)
	}

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	data, err := os.ReadFile(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadUnknownSize(t *testing.T) {

	// The server sends the file without a Content-Length: the size stays
	// unknown, so the batch aggregate is indeterminate (-1) while the
	// download runs, and the unknown download drops out of the total once
	// it settles.
	content := bytes.Repeat([]byte("u"), 200)

	release := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		w.WriteHeader(http.StatusOK) // no Content-Length: chunked

		rec.write(r, w, content[:10])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-release // hold the body open until the aggregate is observed

		rec.write(r, w, content[10:])
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { rec.check(t) })

	dir := t.TempDir()

	var once sync.Once

	sawUnknown := false

	for ev := range Download(context.Background(), []DownloadRequest{
		{Url: srv.URL + "/data", TargetDir: dir},
	}, EventsEvery(10*time.Millisecond)) {

		if ev.Type == DetDownloading && ev.TotalBytes == -1 {
			sawUnknown = true
			once.Do(func() { close(release) })
		}
	}

	if !sawUnknown {
		t.Fatal("never saw an indeterminate aggregate while the size was unknown")
	}

	data, err := os.ReadFile(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadRestartUpdatesTotal(t *testing.T) {

	// The partial is resumable against the probe's 206, but the transfer
	// comes back as a 200 with a different size: the restart refreshes
	// the facts, and the refreshed size must feed the batch aggregate.
	oldContent := bytes.Repeat([]byte("o"), 100)
	newContent := bytes.Repeat([]byte("n"), 150)

	release := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			// Probe: 206 with the old size.
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(oldContent)))
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusPartialContent)

			rec.write(r, w, oldContent[:1])

			return
		}

		// Transfer: 200 with a different size, stalled mid-body so a
		// progress tick observes the refreshed total.
		w.Header().Set("Content-Length", strconv.Itoa(len(newContent)))
		w.Header().Set("ETag", `"v2"`)
		w.WriteHeader(http.StatusOK)

		rec.write(r, w, newContent[:10])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-release // hold the transfer open until the aggregate is observed

		rec.write(r, w, newContent[10:])
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { rec.check(t) })

	dir := t.TempDir()

	// A 40-byte partial that the probe's validators accept for resume.
	if err := os.WriteFile(filepath.Join(dir, "data"+partialExt), oldContent[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	var once sync.Once

	var sawRestart, sawTick bool

	for ev := range Download(context.Background(), []DownloadRequest{
		{Url: srv.URL + "/data", TargetDir: dir, Etag: `"v1"`},
	}, EventsEvery(10*time.Millisecond)) {

		if ev.Type == DetRestarting {
			if ev.Response == nil || ev.Response.Size != int64(len(newContent)) {
				t.Errorf("restarting response size = %+v, want %d", ev.Response, len(newContent))
			}

			sawRestart = true
		}

		if ev.Type == DetDownloading && ev.TotalBytes == int64(len(newContent)) {
			sawTick = true
			once.Do(func() { close(release) })
		}
	}

	if !sawRestart {
		t.Error("never saw a restart event")
	}

	if !sawTick {
		t.Error("never saw the aggregate report the refreshed size")
	}

	data, err := os.ReadFile(filepath.Join(dir, "data"))
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, newContent) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadPartialOversized(t *testing.T) {

	content := bytes.Repeat([]byte("o"), 50)

	h := &rangeHandler{content: content, etag: `"v1"`}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	if err := os.WriteFile(finalPath+partialExt, bytes.Repeat([]byte("x"), 80), 0o644); err != nil {
		t.Fatal(err)
	}

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Etag:      `"v1"`,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	data, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadEmptyFile(t *testing.T) {

	h := &rangeHandler{content: nil, etag: `"v0"`}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/empty.bin",
		TargetDir: dir,
	})

	// Probe 416 bytes */0: empty file, no transfer needed.
	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	if events[1].TotalBytes != 0 {
		t.Errorf("total = %d, want 0", events[1].TotalBytes)
	}

	st, err := os.Stat(filepath.Join(dir, "empty.bin"))
	if err != nil {
		t.Fatal(err)
	}

	if st.Size() != 0 {
		t.Errorf("size = %d", st.Size())
	}
}

func TestDownloadProbe416WithSize(t *testing.T) {

	content := bytes.Repeat([]byte("n"), 300)

	h := &rangeHandler{content: content, probe416: true}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	// The probe learned size 300 without range support: fresh full download.
	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	if events[1].TotalBytes != 300 {
		t.Errorf("total = %d", events[1].TotalBytes)
	}

	data, err := os.ReadFile(filepath.Join(dir, "data.bin"))
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(data, content) {
		t.Fatal("content mismatch")
	}
}

func TestDownloadHTTPError(t *testing.T) {

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))

	t.Cleanup(srv.Close)

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/missing",
		TargetDir: t.TempDir(),
	})

	wantStatuses(t, events, DetResolving, DetError)

	err := events[1].Error

	if err == nil || !strings.Contains(err.Error(), "unexpected HTTP status: 404") {
		t.Fatalf("error = %v", err)
	}

	if !errors.Is(err, ErrHttpStatus) {
		t.Errorf("error = %v, want ErrHttpStatus matchable", err)
	}
}

func TestDownloadRedirect(t *testing.T) {

	content := []byte("redirected content")

	h := &rangeHandler{content: content}

	mux := http.NewServeMux()

	mux.Handle("/target", h)

	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
	})

	srv := httptest.NewServer(mux)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	dir := t.TempDir()

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/start",
		TargetDir: dir,
	})

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	resp := events[1].Response

	if resp == nil {
		t.Fatal("resolved event has no response")
	}

	if resp.Url != srv.URL+"/target" {
		t.Errorf("resolved url = %q", resp.Url)
	}

	if _, err := os.Stat(filepath.Join(dir, "target")); err != nil {
		t.Errorf("resolved file missing: %v", err)
	}
}

func TestRedirectHeaderInheritance(t *testing.T) {

	content := []byte("redirected content")

	var mu sync.Mutex

	var gotToken string

	target := &rangeHandler{
		content: content,
		onRequest: func(r *http.Request) {
			if tok := r.Header.Get("X-Token"); tok != "" {
				mu.Lock()
				gotToken = tok
				mu.Unlock()
			}
		},
	}

	mux := http.NewServeMux()

	mux.Handle("/target", target)

	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
	})

	srv := httptest.NewServer(mux)

	t.Cleanup(srv.Close)

	dir := t.TempDir()

	collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/start",
		TargetDir: dir,
		Header:    http.Header{"X-Token": []string{"secret"}},
	})

	mu.Lock()

	token := gotToken

	mu.Unlock()

	if token != "secret" {
		t.Errorf("same-host redirect hop X-Token = %q, want %q (net/http did not forward the header)", token, "secret")
	}
}

func TestRedirectHeaderResentOnReturnHop(t *testing.T) {

	content := []byte("redirected content")

	var mu sync.Mutex

	var gotToken string

	target := &rangeHandler{
		content: content,
		onRequest: func(r *http.Request) {
			if tok := r.Header.Get("X-Token"); tok != "" {
				mu.Lock()
				gotToken = tok
				mu.Unlock()
			}
		},
	}

	// host2 bounces the request back to host1's /target, so the redirect
	// chain leaves the initial host and returns: host1 -> host2 -> host1.
	var host1URL string

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, host1URL+"/target", http.StatusTemporaryRedirect)
	}))

	t.Cleanup(srv2.Close)

	mux := http.NewServeMux()

	mux.Handle("/target", target)

	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, srv2.URL+"/mid", http.StatusTemporaryRedirect)
	})

	srv1 := httptest.NewServer(mux)

	t.Cleanup(srv1.Close)

	host1URL = srv1.URL

	dir := t.TempDir()

	collect(t, context.Background(), DownloadRequest{
		Url:       srv1.URL + "/start",
		TargetDir: dir,
		Header:    http.Header{"X-Token": []string{"secret"}},
	})

	mu.Lock()

	token := gotToken

	mu.Unlock()

	if token != "secret" {
		t.Errorf("return hop to the initial host X-Token = %q, want %q", token, "secret")
	}
}

func TestDownloadCancelMidTransfer(t *testing.T) {

	content := bytes.Repeat([]byte("s"), 2000)

	stall := make(chan struct{})

	var rec writeRecorder

	var transferCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Content-Range", "bytes 0-0/2000")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Length", "2000")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:100])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		if transferCount.Add(1) == 1 {
			<-stall // hold the first transfer open until the test cancels
		}

		rec.write(r, w, content[100:])
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() {
		close(stall)

		// No rec.check here: response-write errors after the client
		// cancelled are expected and not asserted.
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()

	var events []DownloadEvent

	cancelled := false

	for ev := range Download(ctx, []DownloadRequest{{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	}}, EventsEvery(50*time.Millisecond)) {

		events = append(events, ev)

		// Cancel once progress shows bytes on disk, so the kept
		// partial is non-empty deterministically.
		if ev.Type == DetDownloading && ev.DownloadedBytes > 0 && !cancelled {
			cancel()
			cancelled = true
		}
	}

	if !cancelled {
		t.Fatal("never reached Downloading")
	}

	var last DownloadEvent

	for _, ev := range events {
		if isTerminal(ev.Type) {
			last = ev
		}
	}

	if last.Type != DetError || last.Error == nil || !errors.Is(last.Error, ErrCancelled) {
		t.Fatalf("last event = %+v", last)
	}

	st, err := os.Stat(filepath.Join(dir, "data.bin") + partialExt)
	if err != nil {
		t.Fatal(err)
	}

	if st.Size() == 0 {
		t.Error("partial is empty")
	}
}

func TestDownloadEarlyBreak(t *testing.T) {

	// The server sends one chunk, then holds the transfer open so the
	// aggregate progress tick fires while bytes are already on disk.
	content := bytes.Repeat([]byte("e"), 10000)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/10000")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("Content-Length", "10000")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:200])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-stall // hold the transfer open until the test finishes
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { close(stall) })

	// No write-error check: after the consumer breaks, server-side write
	// failures are expected and not asserted.

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	sawDownloading := false

	for ev := range Download(context.Background(), []DownloadRequest{{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	}}, EventsEvery(50*time.Millisecond)) {
		if ev.Type == DetDownloading && ev.DownloadedBytes > 0 {
			sawDownloading = true
			break // consumer stops at the first progress with bytes on disk
		}
	}

	if !sawDownloading {
		t.Fatal("never reached a Downloading event with bytes on disk")
	}

	st, err := os.Stat(finalPath + partialExt)
	if err != nil {
		t.Fatal(err)
	}

	if st.Size() == 0 {
		t.Error("partial empty after break")
	}

	if _, err := os.Stat(finalPath); !errors.Is(err, os.ErrNotExist) {
		t.Error("final file exists after break")
	}
}

func TestDownloadTransferInterrupted(t *testing.T) {

	content := bytes.Repeat([]byte("i"), 200)

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/200")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		// Transfer: claim 200 bytes, send 40, then kill the connection.
		w.Header().Set("Content-Length", "200")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:40])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}

			conn.Close()
		}
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { rec.check(t) })

	dir := t.TempDir()

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	last := events[len(events)-1]

	if last.Type != DetError || last.Error == nil || !strings.Contains(last.Error.Error(), "transfer failed") {
		t.Fatalf("last = %+v", last)
	}

	st, err := os.Stat(filepath.Join(dir, "data.bin") + partialExt)
	if err != nil {
		t.Fatal(err)
	}

	if st.Size() == 0 || st.Size() > 40 {
		t.Errorf("partial size = %d", st.Size())
	}
}

func TestDownloadSizeMismatch(t *testing.T) {

	// The probe announces 200 bytes; the transfer sends fewer with a clean
	// (chunked) end-of-body, so Stage 7 catches the mismatch.
	content := bytes.Repeat([]byte("m"), 200)

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/200")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:60])

		if f, ok := w.(http.Flusher); ok {
			f.Flush() // commits to chunked encoding
		}

		// Return without more writes: clean chunked termination.
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { rec.check(t) })

	dir := t.TempDir()

	finalPath := filepath.Join(dir, "data.bin")

	events := collect(t, context.Background(), DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
	})

	last := events[len(events)-1]

	if last.Type != DetError || last.Error == nil || !strings.Contains(last.Error.Error(), "size mismatch") {
		t.Fatalf("last = %+v", last)
	}

	if !errors.Is(last.Error, ErrSizeMismatch) {
		t.Errorf("error = %v, want ErrSizeMismatch matchable", last.Error)
	}

	if _, err := os.Stat(finalPath + partialExt); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("partial not deleted: %v", err)
	}
}

func TestDownloadInvalidRequests(t *testing.T) {

	cases := []struct {
		name string
		req  DownloadRequest
		want string // substring the error message must contain
	}{
		{"empty url", DownloadRequest{}, "invalid URL scheme"},
		{"bad scheme", DownloadRequest{Url: "ftp://example.com/f"}, "invalid URL scheme"},
		{"empty host", DownloadRequest{Url: "http://"}, "empty host"},
		{"bad parse", DownloadRequest{Url: "http://[::1"}, "cannot parse URL"},
		{"target name dotdot", DownloadRequest{Url: "http://x/f", TargetFilename: ".."}, "invalid target name"},
		{"target name escape", DownloadRequest{Url: "http://x/f", TargetFilename: "../evil"}, "invalid target name"},
		{"negative estimated size", DownloadRequest{Url: "http://x/f", EstimatedSize: -5}, "EstimatedSize must be >= 0"},
		{"reserved range header", DownloadRequest{Url: "http://x/f", Header: http.Header{"Range": []string{"bytes=0-1"}}}, "managed by drip"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			events := collect(t, context.Background(), tc.req)

			if len(events) != 1 || events[0].Type != DetError {
				t.Fatalf("events = %v", statusNames(events))
			}

			if events[0].Error == nil || !strings.Contains(events[0].Error.Error(), tc.want) {
				t.Errorf("error = %v, want substring %q", events[0].Error, tc.want)
			}

			if events[0].Response != nil || events[0].TotalBytes != -1 {
				t.Errorf("stage 1 event fields: %+v", events[0])
			}
		})
	}
}

func TestFilenameResolution(t *testing.T) {

	content := []byte("f")

	cases := []struct {
		name    string
		headers map[string]string
		path    string
		target  string
		want    string // expected final base name; "" = ErrNameUnresolved error
	}{
		{"cd filename", map[string]string{"Content-Disposition": `attachment; filename="cd.zip"`}, "/url.zip", "", "cd.zip"},
		{"cd filename token", map[string]string{"Content-Disposition": "attachment; filename=plain.zip"}, "/url.zip", "", "plain.zip"},
		{"cd filename* preferred", map[string]string{"Content-Disposition": "attachment; filename=plain.zip; filename*=UTF-8''caf%C3%A9%20menu.zip"}, "/url.zip", "", "café menu.zip"},
		{"cd filename* bad charset falls back", map[string]string{"Content-Disposition": "attachment; filename=plain.zip; filename*=ISO-8859-1''x.zip"}, "/url.zip", "", "plain.zip"},
		{"url path", nil, "/downloads/data.bin", "", "data.bin"},
		{"explicit target wins", map[string]string{"Content-Disposition": `attachment; filename="cd.zip"`}, "/url.zip", "explicit.bin", "explicit.bin"},
		{"trailing slash unresolved", nil, "/downloads/", "", ""},
		{"encoded dotdot unresolved", nil, "/%2e%2e", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

				for k, v := range tc.headers {
					w.Header().Set(k, v)
				}

				w.Header().Set("Content-Length", strconv.Itoa(len(content)))
				w.WriteHeader(http.StatusOK)

				if _, err := w.Write(content); err != nil {
					t.Errorf("write: %v", err)
				}
			}))

			t.Cleanup(srv.Close)

			dir := t.TempDir()

			events := collect(t, context.Background(), DownloadRequest{
				Url:            srv.URL + tc.path,
				TargetDir:      dir,
				TargetFilename: tc.target,
			})

			if tc.want == "" {
				// The name is only known after the probe, so the
				// resolving event precedes the error.
				wantStatuses(t, events, DetResolving, DetError)

				if events[1].Error == nil || !errors.Is(events[1].Error, ErrNameUnresolved) {
					t.Errorf("error = %v, want ErrNameUnresolved", events[1].Error)
				}

				return
			}

			wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

			if events[1].Response == nil {
				t.Fatal("resolved event has no response")
			}

			if _, err := os.Stat(filepath.Join(dir, tc.want)); err != nil {
				t.Errorf("resolved file %q: %v", tc.want, err)
			}
		})
	}
}

func TestDownloadRequestIsCopied(t *testing.T) {

	content := []byte("copied")

	h := &rangeHandler{content: content}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	otherDir := t.TempDir()

	req := DownloadRequest{
		Url:       srv.URL + "/data.bin",
		TargetDir: dir,
		Header:    http.Header{"X-A": []string{"1"}},
	}

	var events []DownloadEvent

	for ev := range Download(context.Background(), []DownloadRequest{req}) {

		events = append(events, ev)

		if ev.Type == DetResolved {
			// Mutating the caller's request mid-run must not affect it.
			req.TargetDir = otherDir
			req.Header.Set("X-A", "2")
		}
	}

	wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

	if _, err := os.Stat(filepath.Join(dir, "data.bin")); err != nil {
		t.Errorf("file not in original dir: %v", err)
	}

	for _, ev := range events {
		if ev.Type == DetDownloading {
			continue // the aggregate event has no Request
		}

		if ev.Request == &req {
			t.Fatal("event Request aliases the caller's request")
		}

		if ev.Request.TargetDir != dir {
			t.Errorf("request copy target dir = %q", ev.Request.TargetDir)
		}

		if ev.Request.Header.Get("X-A") != "1" {
			t.Errorf("request copy header X-A = %q", ev.Request.Header.Get("X-A"))
		}
	}
}

func TestTerminalEventInvariant(t *testing.T) {

	check := func(name string, events []DownloadEvent) {

		t.Helper()

		if len(events) == 0 {
			t.Fatalf("%s: empty sequence", name)
		}

		last := events[len(events)-1]

		if !isTerminal(last.Type) {
			t.Errorf("%s: last event %v not terminal", name, last.Type)
		}

		n := 0

		for _, ev := range events {
			if isTerminal(ev.Type) {
				n++
			}
		}

		if n != 1 {
			t.Errorf("%s: %d terminal events", name, n)
		}
	}

	content := bytes.Repeat([]byte("t"), 100)

	h := &rangeHandler{content: content, etag: `"v1"`}

	srv := newTestServer(t, h)

	base := DownloadRequest{Url: srv.URL + "/data.bin", Etag: `"v1"`}

	dir := t.TempDir()

	check("fresh", collect(t, context.Background(),
		DownloadRequest{Url: base.Url, TargetDir: dir, Etag: base.Etag}))

	dir2 := t.TempDir()

	fp := filepath.Join(dir2, "data.bin")

	if err := os.WriteFile(fp, content, 0o644); err != nil {
		t.Fatal(err)
	}

	check("uptodate", collect(t, context.Background(),
		DownloadRequest{Url: base.Url, TargetDir: dir2, Etag: base.Etag}))

	dir3 := t.TempDir()

	fp3 := filepath.Join(dir3, "data.bin")

	if err := os.WriteFile(fp3, content, 0o644); err != nil {
		t.Fatal(err)
	}

	check("exists-unverified", collect(t, context.Background(),
		DownloadRequest{Url: srv.URL + "/data.bin", TargetDir: dir3}))

	dir4 := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir4, "data.bin")+partialExt, content[:40], 0o644); err != nil {
		t.Fatal(err)
	}

	check("resume", collect(t, context.Background(),
		DownloadRequest{Url: base.Url, TargetDir: dir4, Etag: base.Etag}))

	srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))

	t.Cleanup(srv404.Close)

	check("http-error", collect(t, context.Background(),
		DownloadRequest{Url: srv404.URL + "/x", TargetDir: t.TempDir()}))

	hEmpty := &rangeHandler{}

	srvEmpty := newTestServer(t, hEmpty)

	check("empty-file", collect(t, context.Background(),
		DownloadRequest{Url: srvEmpty.URL + "/empty", TargetDir: t.TempDir()}))
}

func TestDownloadBatch(t *testing.T) {

	content := bytes.Repeat([]byte("b"), 50)

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.URL.Path == "/bad" {
			http.NotFound(w, r)
			return
		}

		rec.write(r, w, content)
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { rec.check(t) })

	dir := t.TempDir()

	reqs := []DownloadRequest{
		{Url: srv.URL + "/one", TargetDir: dir},
		{Url: "ftp://example.com/x", TargetDir: dir}, // invalid shape: reported up front
		{Url: srv.URL + "/bad", TargetDir: dir},
		{Url: srv.URL + "/two", TargetDir: dir},
	}

	var events []DownloadEvent

	for ev := range Download(context.Background(), reqs) {
		events = append(events, ev)
	}

	// The up-front shape error is reported first, with its index.
	if events[0].Index != 1 || events[0].Type != DetError {
		t.Fatalf("first event = index %d %v", events[0].Index, events[0].Type)
	}

	byIndex := map[int][]DownloadEvent{}

	for _, ev := range events {
		if ev.Type == DetDownloading {
			if ev.Index != -1 || ev.Request != nil {
				t.Fatalf("aggregate event fields: index %d request %v", ev.Index, ev.Request)
			}

			continue
		}

		byIndex[ev.Index] = append(byIndex[ev.Index], ev)
	}

	want := map[int][]DownloadEventType{
		0: {DetResolving, DetResolved, DetStarting, DetCompleted},
		1: {DetError}, // up-front shape error only; no download runs
		2: {DetResolving, DetError},
		3: {DetResolving, DetResolved, DetStarting, DetCompleted},
	}

	if len(byIndex) != len(want) {
		t.Fatalf("got %d indices, want %d", len(byIndex), len(want))
	}

	for idx, wantSeq := range want {

		var got []DownloadEventType

		for _, ev := range byIndex[idx] {
			got = append(got, ev.Type)
		}

		if !slices.Equal(got, wantSeq) {
			t.Errorf("index %d statuses %v, want %v", idx, got, wantSeq)
		}
	}

	for _, name := range []string{"one", "two"} {

		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}

		if !bytes.Equal(data, content) {
			t.Errorf("%s content mismatch", name)
		}
	}

	if _, err := os.Stat(filepath.Join(dir, "bad")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("bad file exists: %v", err)
	}
}

func TestDownloadTargetConflict(t *testing.T) {

	content := []byte("conflict content")

	h := &rangeHandler{content: content}

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	dir := t.TempDir()

	// Two requests in one batch resolve to the same target file; the second
	// must be reported as a conflict instead of racing the first.
	reqs := []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: dir, TargetFilename: "shared.bin"},
		{Url: srv.URL + "/b", TargetDir: dir, TargetFilename: "shared.bin"},
	}

	var conflicts, completed int

	for ev := range Download(context.Background(), reqs) {
		if ev.Type == DetError && errors.Is(ev.Error, ErrTargetConflict) {
			conflicts++
		} else if ev.Type == DetCompleted {
			completed++
		}
	}

	if conflicts != 1 {
		t.Errorf("target conflicts = %d, want 1", conflicts)
	}

	if completed != 1 {
		t.Errorf("completed downloads = %d, want 1", completed)
	}

	if _, err := os.Stat(filepath.Join(dir, "shared.bin")); err != nil {
		t.Errorf("winner file missing: %v", err)
	}
}

func TestTargetConflictCaseFold(t *testing.T) {

	// The claim key is lowercased unconditionally, so names differing
	// only in case fold to one key and the second download conflicts —
	// on case-sensitive systems too (a.bin vs A.bin is a false
	// conflict, accepted).
	content := []byte("case content")

	h := &rangeHandler{content: content}

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	dir := t.TempDir()

	reqs := []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: dir, TargetFilename: "a.bin"},
		{Url: srv.URL + "/b", TargetDir: dir, TargetFilename: "A.bin"},
	}

	var conflicts, completed int

	for ev := range Download(context.Background(), reqs) {
		if ev.Type == DetError && errors.Is(ev.Error, ErrTargetConflict) {
			conflicts++
		} else if ev.Type == DetCompleted {
			completed++
		}
	}

	if conflicts != 1 || completed != 1 {
		t.Errorf("conflicts = %d, completed = %d, want 1, 1", conflicts, completed)
	}

	// The winner downloaded under one of the two names; the loser
	// conflicted before writing. Which name won is racy, so either
	// stat finding the file is enough.
	_, errA := os.Stat(filepath.Join(dir, "a.bin"))
	_, errB := os.Stat(filepath.Join(dir, "A.bin"))

	if errA != nil && errB != nil {
		t.Errorf("neither a.bin nor A.bin exists: %v, %v", errA, errB)
	}
}

func TestTargetConflictRelAbsDir(t *testing.T) {

	// A relative and an absolute TargetDir that resolve to the same
	// directory must claim the same key: the directory is made absolute
	// before the claim, so the second download conflicts.
	content := []byte("relob content")

	h := &rangeHandler{content: content}

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	base := t.TempDir()

	t.Chdir(base)

	reqs := []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: "dl", TargetFilename: "shared.bin"},
		{Url: srv.URL + "/b", TargetDir: filepath.Join(base, "dl"), TargetFilename: "shared.bin"},
	}

	var conflicts, completed int

	for ev := range Download(context.Background(), reqs) {
		if ev.Type == DetError && errors.Is(ev.Error, ErrTargetConflict) {
			conflicts++
		} else if ev.Type == DetCompleted {
			completed++
		}
	}

	if conflicts != 1 || completed != 1 {
		t.Errorf("conflicts = %d, completed = %d, want 1, 1", conflicts, completed)
	}

	if _, err := os.Stat(filepath.Join(base, "dl", "shared.bin")); err != nil {
		t.Errorf("winner file missing: %v", err)
	}
}

func TestDownloadTargetNotDirectory(t *testing.T) {

	// The target directory path is occupied by a file: MkdirAll fails and
	// the download reports it instead of hanging or panicking.
	content := []byte("notdir content")

	h := &rangeHandler{content: content}

	srv := httptest.NewServer(h)

	t.Cleanup(srv.Close)

	t.Cleanup(func() { h.check(t) })

	dir := t.TempDir()

	blocker := filepath.Join(dir, "dl")

	if err := os.WriteFile(blocker, []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}

	var last DownloadEvent

	for ev := range Download(context.Background(), []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: blocker, TargetFilename: "x.bin"},
	}) {
		if isTerminal(ev.Type) {
			last = ev
		}
	}

	if last.Type != DetError || !strings.Contains(last.Error.Error(), "cannot create target directory") {
		t.Errorf("last event = %+v, want DetError about creating the target directory", last)
	}
}

func TestDownloadOneCounterSettle(t *testing.T) {

	// The batch aggregate sums each download's size and downloaded
	// counters, so a download that ends without transferring must leave
	// them agreeing: an up-to-date file counts as fully downloaded, and
	// a failed download settles its size to the bytes that arrived.
	// downloadOne is driven directly so the counters can be inspected at
	// the end of each download.
	content := bytes.Repeat([]byte("c"), 50)

	t.Run("up-to-date counts the file size", func(t *testing.T) {

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(content)))
			w.WriteHeader(http.StatusOK)
			w.Write(content)
		}))

		t.Cleanup(srv.Close)

		dir := t.TempDir()

		// The final file already exists at the remote size: with
		// size-only validation the download is up to date.
		if err := os.WriteFile(filepath.Join(dir, "data"), content, 0o644); err != nil {
			t.Fatal(err)
		}

		var events []DownloadEvent

		rs := &runState{
			req: &DownloadRequest{Url: srv.URL + "/data", TargetDir: dir},
		}

		rs.ctx = context.Background()
		rs.sizeOnlyValidation = true
		rs.claims = &targetClaims{m: make(map[string]int)}
		rs.send = func(ev DownloadEvent) bool {
			events = append(events, ev)

			return true
		}

		rs.downloadOne()

		if rs.size.Load() != int64(len(content)) || rs.downloaded.Load() != int64(len(content)) {
			t.Errorf("size = %d, downloaded = %d, want %d", rs.size.Load(), rs.downloaded.Load(), len(content))
		}

		if len(events) == 0 {
			t.Fatal("no events")
		}

		if got := events[len(events)-1].Type; got != DetValidFileExists {
			t.Errorf("last event type = %v, want DetValidFileExists", got)
		}
	})

	t.Run("error settles size to downloaded", func(t *testing.T) {

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		}))

		t.Cleanup(srv.Close)

		var events []DownloadEvent

		rs := &runState{
			req: &DownloadRequest{Url: srv.URL + "/missing", TargetDir: t.TempDir()},
		}

		rs.ctx = context.Background()
		rs.claims = &targetClaims{m: make(map[string]int)}
		rs.send = func(ev DownloadEvent) bool {
			events = append(events, ev)

			return true
		}

		rs.downloadOne()

		if rs.size.Load() != 0 || rs.downloaded.Load() != 0 {
			t.Errorf("size = %d, downloaded = %d, want 0, 0", rs.size.Load(), rs.downloaded.Load())
		}

		if len(events) == 0 {
			t.Fatal("no events")
		}

		if got := events[len(events)-1].Type; got != DetError {
			t.Errorf("last event type = %v, want DetError", got)
		}
	})
}

func TestBatchAggregateProgress(t *testing.T) {

	// The transfer sends one chunk, then holds the connection open so the
	// aggregate progress event fires while the size is already settled.
	content := bytes.Repeat([]byte("a"), 500)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/500")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("Content-Length", "500")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:200])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-stall // hold the transfer open until the test cancels
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { close(stall) })

	dir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sawAggregate bool

	var last DownloadEvent

	for ev := range Download(ctx, []DownloadRequest{{
		Url:       srv.URL + "/big",
		TargetDir: dir,
	}}, EventsEvery(50*time.Millisecond)) {

		if isTerminal(ev.Type) {
			last = ev
		}

		if ev.Type == DetDownloading && ev.DownloadedBytes > 0 && !sawAggregate {
			if ev.Index != -1 || ev.Request != nil {
				t.Fatalf("aggregate event fields: index %d request %v", ev.Index, ev.Request)
			}

			if ev.TotalBytes != int64(len(content)) {
				t.Errorf("aggregate TotalBytes = %d, want %d", ev.TotalBytes, len(content))
			}

			sawAggregate = true

			cancel() // stop the held transfer; the DetError must still arrive
		}
	}

	if !sawAggregate {
		t.Fatal("never saw an aggregate DetDownloading event with bytes on disk")
	}

	if last.Type != DetError || last.Error == nil || !errors.Is(last.Error, ErrCancelled) {
		t.Fatalf("last event after cancel = %+v", last)
	}
}

func TestBatchFinalAggregateSettlesTotals(t *testing.T) {

	// The batch ends with a settled aggregate: the last event the consumer
	// receives reports downloaded equal to TotalBytes, so the final totals
	// are visible instead of a stale mid-batch tick.
	content := bytes.Repeat([]byte("x"), 1000)

	h := &rangeHandler{content: content}

	srv := newTestServer(t, h)

	dir := t.TempDir()

	var last DownloadEvent

	for ev := range Download(context.Background(), []DownloadRequest{
		{Url: srv.URL + "/data.bin", TargetDir: dir},
	}) {
		last = ev
	}

	if last.Type != DetDownloading || last.Index != -1 || last.Request != nil {
		t.Fatalf("last event = %+v, want batch-aggregate DetDownloading", last)
	}

	if last.DownloadedBytes != last.TotalBytes || last.TotalBytes != int64(len(content)) {
		t.Errorf("final aggregate downloaded %d, total %d, want %d", last.DownloadedBytes, last.TotalBytes, len(content))
	}
}

func TestCancelWhileWaiting(t *testing.T) {

	// With MaxDownloads(2) only two of four stalled downloads can run; the
	// rest wait for a slot. Cancelling must not strand the waiters: every
	// download still emits exactly one terminal event and settles its size
	// through end, so the batch aggregate can resolve.
	content := bytes.Repeat([]byte("a"), 500)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/500")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("Content-Length", "500")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:200])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-stall // hold the transfer open until the test cancels
	}))

	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stall) })

	dir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reqs := []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: dir},
		{Url: srv.URL + "/b", TargetDir: dir},
		{Url: srv.URL + "/c", TargetDir: dir},
		{Url: srv.URL + "/d", TargetDir: dir},
	}

	resolved := map[int]bool{}
	terminals := map[int]int{}
	sawWaitingAggregate := false

	for ev := range Download(ctx, reqs, MaxDownloads(2), EventsEvery(10*time.Millisecond)) {

		if ev.Type == DetResolved {
			resolved[ev.Index] = true
			continue
		}

		// Once both runners settled and the waiters have not, the aggregate
		// is indeterminate; that event is the deterministic point to cancel.
		if ev.Type == DetDownloading && len(resolved) == 2 && ev.TotalBytes == -1 && !sawWaitingAggregate {
			sawWaitingAggregate = true
			cancel()
		}

		if terminalType(ev.Type) {
			terminals[ev.Index]++

			if ev.Type != DetError || !errors.Is(ev.Error, ErrCancelled) {
				t.Errorf("download %d terminal = %v (%v), want DetError with ErrCancelled", ev.Index, ev.Type, ev.Error)
			}
		}
	}

	if !sawWaitingAggregate {
		t.Fatal("never saw an indeterminate aggregate while downloads waited")
	}

	if !resolved[0] || !resolved[1] || len(resolved) != 2 {
		t.Errorf("downloads that ran = %v, want indexes 0 and 1", resolved)
	}

	for i := 0; i < 4; i++ {
		if terminals[i] != 1 {
			t.Errorf("download %d terminal events = %d, want 1", i, terminals[i])
		}
	}
}

func TestNoGoroutinesAfterBreak(t *testing.T) {

	// Breaking out of the range loop must leave no batch goroutines behind:
	// the workers drain the queue through the abort channel and the
	// cancelled context, and the sequence does not return until they have.
	// Keep-alives are off so idle-connection goroutines cannot muddy the
	// count, and the stalled handler watches the request context so server
	// goroutines die with the client instead of waiting for cleanup.
	content := bytes.Repeat([]byte("a"), 500)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		switch {
		case r.URL.Path == "/warm":
			fmt.Fprint(w, "ok")
		case r.Header.Get("Range") == "bytes=0-0":
			w.Header().Set("Content-Range", "bytes 0-0/500")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
		default:
			w.Header().Set("Content-Length", "500")
			w.WriteHeader(http.StatusOK)
			rec.write(r, w, content[:200])

			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}

			select {
			case <-stall:
			case <-r.Context().Done(): // client gone; die with it
			}
		}
	}))

	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stall) })

	dir := t.TempDir()

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	// Warm the server so nothing it spawns lazily is mistaken for a leak,
	// give the warm-up connection's goroutines a moment to exit, then take
	// the baseline.
	warmResp, err := client.Get(srv.URL + "/warm")
	if err != nil {
		t.Fatal(err)
	}

	warmResp.Body.Close()

	time.Sleep(50 * time.Millisecond)

	baseline := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reqs := []DownloadRequest{
		{Url: srv.URL + "/one", TargetDir: dir, Client: client},
		{Url: srv.URL + "/two", TargetDir: dir, Client: client},
	}

	// One worker: the first download stalls in transfer, the second waits
	// for the slot. Leaving after the first event exercises both.
	for range Download(ctx, reqs, MaxDownloads(1)) {

		if n := runtime.NumGoroutine(); n <= baseline {
			t.Errorf("batch goroutines not visible while running: %d, baseline %d", n, baseline)
		}

		break // consumer gone: the batch must unwind completely
	}

	// The sequence returned only after its workers were waited for; the
	// channel closer and the torn-down connections finish a moment later.
	deadline := time.Now().Add(5 * time.Second)

	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	if n := runtime.NumGoroutine(); n > baseline {
		t.Errorf("goroutines leaked after break: %d, baseline %d", n, baseline)
	}
}

func TestDownloadSubBlockProgress(t *testing.T) {

	// The body is smaller than any read buffer the library could use, so a
	// copy that counts only full blocks would report no progress while the
	// connection is held open. The bytes must surface as they are written.
	content := bytes.Repeat([]byte("a"), 200)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/500")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("Content-Length", "500")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content)

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-stall // the body is complete but the connection is held open
	}))

	t.Cleanup(srv.Close)

	t.Cleanup(func() { close(stall) })

	dir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var last DownloadEvent

	sawBytes := false

	for ev := range Download(ctx, []DownloadRequest{{
		Url:       srv.URL + "/small.bin",
		TargetDir: dir,
	}}, EventsEvery(50*time.Millisecond)) {

		if isTerminal(ev.Type) {
			last = ev
		}

		if ev.Type == DetDownloading && ev.DownloadedBytes > 0 && !sawBytes {
			sawBytes = true

			cancel() // the bytes are on disk; stop the held connection
		}
	}

	if !sawBytes {
		t.Fatal("never saw a DetDownloading event with bytes on disk")
	}

	if last.Type != DetError || last.Error == nil || !errors.Is(last.Error, ErrCancelled) {
		t.Fatalf("last event after cancel = %+v", last)
	}

	st, err := os.Stat(filepath.Join(dir, "small.bin") + partialExt)
	if err != nil {
		t.Fatal(err)
	}

	if st.Size() == 0 {
		t.Error("partial is empty")
	}
}

func TestSizeOnlyValidation(t *testing.T) {

	content := []byte("hello world")

	h := &rangeHandler{content: content} // no validators

	srv := newTestServer(t, h)

	t.Run("size match is sufficient", func(t *testing.T) {

		dir := t.TempDir()

		finalPath := filepath.Join(dir, "data.bin")

		if err := os.WriteFile(finalPath, content, 0o644); err != nil {
			t.Fatal(err)
		}

		events := collect(t, context.Background(), DownloadRequest{
			Url:       srv.URL + "/data.bin",
			TargetDir: dir,
		}, SizeOnlyValidation())

		wantStatuses(t, events, DetResolving, DetResolved, DetValidFileExists)
	})

	t.Run("size mismatch re-downloads", func(t *testing.T) {

		dir := t.TempDir()

		finalPath := filepath.Join(dir, "data.bin")

		if err := os.WriteFile(finalPath, []byte("short"), 0o644); err != nil {
			t.Fatal(err)
		}

		events := collect(t, context.Background(), DownloadRequest{
			Url:       srv.URL + "/data.bin",
			TargetDir: dir,
		}, SizeOnlyValidation())

		wantStatuses(t, events, DetResolving, DetResolved, DetStarting, DetCompleted)

		data, err := os.ReadFile(finalPath)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(data, content) {
			t.Error("content mismatch")
		}
	})
}

func TestDefaultConcurrencyBounds(t *testing.T) {

	if c := defaultConcurrency(); c < 1 || c > 4 {
		t.Errorf("defaultConcurrency = %d, want [1, 4]", c)
	}
}

func TestTotalBytes(t *testing.T) {

	cases := []struct {
		name  string
		sizes []int64
		want  int64
	}{
		{"nothing settled", []int64{sizeUnsettled, sizeUnsettled}, -1},
		{"partially settled", []int64{100, sizeUnsettled}, -1},
		{"all settled with one unknown size", []int64{100, sizeUnknown}, -1},
		{"settled unknown alone", []int64{sizeUnknown}, -1},
		{"all settled known", []int64{100, 200}, 300},
		{"empty batch", []int64{}, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			runStates := make([]*runState, len(tc.sizes))

			for i, size := range tc.sizes {
				rs := &runState{}
				rs.size.Store(size)
				runStates[i] = rs
			}

			if got := totalBytes(runStates); got != tc.want {
				t.Errorf("totalBytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestDownloadOptions(t *testing.T) {

	c := &downloadConfig{}

	MaxDownloads(3)(c)
	if c.maxDownloads != 3 {
		t.Errorf("maxDownloads = %d, want 3", c.maxDownloads)
	}

	EventsEvery(2 * time.Second)(c)
	if c.eventsEvery != 2*time.Second {
		t.Errorf("eventsEvery = %v, want 2s", c.eventsEvery)
	}

	SizeOnlyValidation()(c)
	if !c.sizeOnlyValidation {
		t.Error("sizeOnlyValidation not set")
	}
}

func TestNoContentLengthSettlesSizeAtCompletion(t *testing.T) {

	// A download with no Content-Length keeps its size unknown (-1) while
	// it transfers, so it must not contribute to the batch total until it
	// ends. At completion the terminal event settles the size to the bytes
	// downloaded, so the aggregate can count them. downloadOne is driven
	// directly so the counters can be inspected at the end.
	content := bytes.Repeat([]byte("u"), 50)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		w.WriteHeader(http.StatusOK) // no Content-Length: chunked

		w.Write(content[:10])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		w.Write(content[10:])
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()

	var events []DownloadEvent

	rs := &runState{
		req: &DownloadRequest{Url: srv.URL + "/data", TargetDir: dir},
	}

	rs.ctx = context.Background()
	rs.claims = &targetClaims{m: make(map[string]int)}
	rs.send = func(ev DownloadEvent) bool {
		events = append(events, ev)

		return true
	}

	rs.downloadOne()

	if rs.size.Load() != int64(len(content)) || rs.downloaded.Load() != int64(len(content)) {
		t.Errorf("size = %d, downloaded = %d, want %d", rs.size.Load(), rs.downloaded.Load(), len(content))
	}

	if len(events) == 0 {
		t.Fatal("no events")
	}

	if got := events[len(events)-1].Type; got != DetCompleted {
		t.Errorf("last event type = %v, want DetCompleted", got)
	}
}

func TestEstimatedSizeCorrectedAtCompletion(t *testing.T) {

	// A download with a wrong EstimatedSize and no Content-Length starts
	// with the estimate as its size, so the aggregate reports the estimate
	// while it runs. At completion the terminal event corrects the size to
	// the bytes actually downloaded, so the aggregate reports the real
	// size. downloadOne is driven directly so the counters can be inspected
	// at the end.
	content := bytes.Repeat([]byte("u"), 50)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		w.WriteHeader(http.StatusOK) // no Content-Length: chunked

		w.Write(content[:10])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		w.Write(content[10:])
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()

	var events []DownloadEvent

	rs := &runState{
		req: &DownloadRequest{Url: srv.URL + "/data", TargetDir: dir, EstimatedSize: 999},
	}

	rs.ctx = context.Background()
	rs.claims = &targetClaims{m: make(map[string]int)}
	rs.send = func(ev DownloadEvent) bool {
		events = append(events, ev)

		return true
	}

	rs.downloadOne()

	if rs.size.Load() != int64(len(content)) || rs.downloaded.Load() != int64(len(content)) {
		t.Errorf("size = %d, downloaded = %d, want %d (estimate corrected)", rs.size.Load(), rs.downloaded.Load(), len(content))
	}

	if len(events) == 0 {
		t.Fatal("no events")
	}

	if got := events[len(events)-1].Type; got != DetCompleted {
		t.Errorf("last event type = %v, want DetCompleted", got)
	}
}

func TestUpToDateNoServerSizeSettlesSize(t *testing.T) {

	// An up-to-date file with no Content-Length from the server has an
	// unknown probe size (-1), but an Etag match still makes the file up to
	// date. The terminal event settles the size to the file size, so the
	// aggregate can count it. downloadOne is driven directly so the counters
	// can be inspected at the end.
	const finalSize = 70

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		w.Header().Set("ETag", `"v1"`)
		w.WriteHeader(http.StatusOK) // no Content-Length: chunked

		w.Write([]byte{0})

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()

	// The final file already exists: the Etag match makes the download up
	// to date even though the server reports no size.
	if err := os.WriteFile(filepath.Join(dir, "data"), bytes.Repeat([]byte("u"), finalSize), 0o644); err != nil {
		t.Fatal(err)
	}

	var events []DownloadEvent

	rs := &runState{
		req: &DownloadRequest{Url: srv.URL + "/data", TargetDir: dir, Etag: `"v1"`},
	}

	rs.ctx = context.Background()
	rs.claims = &targetClaims{m: make(map[string]int)}
	rs.send = func(ev DownloadEvent) bool {
		events = append(events, ev)

		return true
	}

	rs.downloadOne()

	if rs.size.Load() != finalSize || rs.downloaded.Load() != finalSize {
		t.Errorf("size = %d, downloaded = %d, want %d", rs.size.Load(), rs.downloaded.Load(), finalSize)
	}

	if len(events) == 0 {
		t.Fatal("no events")
	}

	if got := events[len(events)-1].Type; got != DetValidFileExists {
		t.Errorf("last event type = %v, want DetValidFileExists", got)
	}
}

func TestCancelBeforeSlotResolvesBatch(t *testing.T) {

	// With MaxDownloads(1) only one download runs at a time and the rest
	// wait for a slot; cancelling while one runs strands the waiters on the
	// cancelled-before-start path. Every download must still emit exactly
	// one terminal event and the batch must resolve, so the cancelled
	// waiters do not strand it. The batch aggregate is not observable after
	// cancellation (the batch ends as soon as the last download settles),
	// so this locks the terminal-event contract; the size settle for the
	// cancelled path is the end helper the other regression tests cover.
	content := bytes.Repeat([]byte("a"), 500)

	stall := make(chan struct{})

	var rec writeRecorder

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/500")
			w.WriteHeader(http.StatusPartialContent)
			rec.write(r, w, content[:1])
			return
		}

		w.Header().Set("Content-Length", "500")
		w.WriteHeader(http.StatusOK)
		rec.write(r, w, content[:200])

		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}

		<-stall // hold the transfer open until the test cancels
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stall) })

	dir := t.TempDir()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reqs := []DownloadRequest{
		{Url: srv.URL + "/a", TargetDir: dir},
		{Url: srv.URL + "/b", TargetDir: dir},
		{Url: srv.URL + "/c", TargetDir: dir},
	}

	resolved := map[int]bool{}
	terminals := map[int]int{}
	sawWaitingAggregate := false

	for ev := range Download(ctx, reqs, MaxDownloads(1), EventsEvery(10*time.Millisecond)) {

		if ev.Type == DetResolved {
			resolved[ev.Index] = true

			continue
		}

		// Once the running download has resolved and the waiters have not,
		// the aggregate is indeterminate; that is the deterministic point
		// to cancel.
		if ev.Type == DetDownloading && len(resolved) == 1 && ev.TotalBytes == -1 && !sawWaitingAggregate {
			sawWaitingAggregate = true

			cancel()
		}

		if terminalType(ev.Type) {
			terminals[ev.Index]++

			if ev.Type != DetError || !errors.Is(ev.Error, ErrCancelled) {
				t.Errorf("download %d terminal = %v (%v), want DetError with ErrCancelled", ev.Index, ev.Type, ev.Error)
			}
		}
	}

	if !sawWaitingAggregate {
		t.Fatal("never saw an indeterminate aggregate while downloads waited")
	}

	if !resolved[0] || len(resolved) != 1 {
		t.Errorf("downloads that ran = %v, want index 0", resolved)
	}

	for i := 0; i < 3; i++ {
		if terminals[i] != 1 {
			t.Errorf("download %d terminal events = %d, want 1", i, terminals[i])
		}
	}
}
