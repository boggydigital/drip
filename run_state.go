package drip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// partialExt is appended to the final path to form the partial path.
	partialExt = ".download"
	// dirMode is the mode used when creating TargetDir.
	dirMode = 0o755
	// fileMode is the mode of created files.
	fileMode = 0o644
)

// writeTestPattern is the CreateTemp pattern for the writability probe in
// checkWritable.
const writeTestPattern = ".dwt-*"

// defaultMaxConnsPerHost caps the simultaneous connections the library's
// default client keeps to any single host. It follows the browser-style
// six-connections-per-host norm: an open connection is cheap for us, but an
// unbounded fan-out can strain an origin site. App-supplied clients are left
// untouched; set Transport.MaxConnsPerHost on them to impose your own limit.
const defaultMaxConnsPerHost = 6

// finalState is the classification of an existing final file.
type finalState int

const (
	// no check applies
	finalUnverifiable finalState = iota
	// all applicable checks pass
	finalUpToDate
	// an applicable check fails
	finalStale
)

// action is the Stage 5 decision.
type action int

const (
	actionFresh action = iota
	actionUpToDate
	actionExistsUnverified
	actionResume
)

// guardKey carries the per-request redirect hygiene state through the
// request context.
type guardKey struct{}

// hygieneGuard is immutable and safe for concurrent use.
type hygieneGuard struct {
	initialHost  string      // host:port of the initial request URL
	initialHttps bool        // initial URL scheme is https
	custom       http.Header // caller-supplied headers, sent to the initial host only
}

// hygieneRoundTripper enforces redirect hygiene: caller-supplied headers are
// injected only on hops to the initial host, and https-to-http downgrades are
// refused. Requests without a guard (not made by drip) pass through
// unchanged.
type hygieneRoundTripper struct {
	base http.RoundTripper
}

// RoundTrip implements http.RoundTripper.
func (t *hygieneRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {

	base := t.base

	if base == nil {
		base = http.DefaultTransport
	}

	g, ok := req.Context().Value(guardKey{}).(*hygieneGuard)

	if !ok {
		return base.RoundTrip(req)
	}

	if g.initialHttps && req.URL.Scheme == "http" {
		return nil, fmt.Errorf("%w to %q", ErrInsecureDowngrade, req.URL.String())
	}

	if req.URL.Host == g.initialHost {
		for k, vs := range g.custom {
			for _, v := range vs {
				req.Header.Set(k, v)
			}
		}
	}

	return base.RoundTrip(req)
}

// runState holds the mutable state of one download within a batch. Derived
// paths (finalPath, tempPath) are computed from stored data, not stored
// themselves.
type runState struct {
	ctx                context.Context
	req                *DownloadRequest
	client             *http.Client
	initialUrl         *url.URL
	resp               *DownloadResponse
	suggested          string
	downloaded         atomic.Int64
	dir                string
	index              int
	sizeOnlyValidation bool
	progress           *batchProgress
	settled            bool
	send               func(DownloadEvent) bool
}

// totalBytes implements the TotalBytes rule: -1 until the probe completes;
// after that the response size when known, otherwise EstimatedSize when > 0,
// otherwise -1.
func (s *runState) totalBytes() int64 {
	if s.resp == nil {
		return -1
	}

	if s.resp.Size >= 0 {
		return s.resp.Size
	}

	if s.req.EstimatedSize > 0 {
		return s.req.EstimatedSize
	}

	return -1
}

// fileName resolves the final file name: the caller's TargetFilename when
// provided, otherwise the name the response suggested (Content-Disposition,
// then the URL path). It is "" when nothing usable was found.
func (s *runState) fileName() string {
	if s.req.TargetFilename != "" {
		return s.req.TargetFilename
	}

	return s.suggested
}

// finalPath is the destination file path: the resolved target directory
// joined with the file name.
func (s *runState) finalPath() string { return filepath.Join(s.dir, s.fileName()) }

// tempPath is the partial file path: the final path plus the partial
// extension.
func (s *runState) tempPath() string { return s.finalPath() + partialExt }

// emit sends one event for this download and reports whether the batch is
// still running.
func (s *runState) emit(typ DownloadEventType, downloaded int64, err error) bool {
	return s.send(DownloadEvent{
		Index:           s.index,
		Request:         s.req,
		Type:            typ,
		DownloadedBytes: downloaded,
		TotalBytes:      s.totalBytes(),
		Response:        s.resp,
		Error:           err,
	})
}

// settle records this download's size contribution to the batch progress
// exactly once: its known remote size, or a marker that the size is unknown.
// It is called after the probe and again when the download finishes (a no-op
// if the probe already settled it).
func (s *runState) settle() {

	if s.settled {
		return
	}

	s.settled = true

	if s.resp != nil && s.resp.Size >= 0 {
		s.progress.expectedSum.Add(s.resp.Size)
	} else {
		s.progress.unknownCount.Add(1)
	}

	s.progress.settledCount.Add(1)
}

// guardCtx derives a context carrying the hygiene guard for the run's
// initial URL.
func (s *runState) guardCtx() context.Context {
	return context.WithValue(s.ctx, guardKey{}, &hygieneGuard{
		initialHost:  s.initialUrl.Host,
		initialHttps: s.initialUrl.Scheme == "https",
		custom:       s.req.Header,
	})
}

// downloadOne executes the eight stages of one download within a batch.
func (s *runState) downloadOne() {

	// Stage 1: prepare the directory.
	dir, u, err := prepareDir(s.req)
	if err != nil {
		s.emit(DetError, 0, err)
		return
	}

	s.dir = dir
	s.initialUrl = u
	s.client = clientFor(s.req)

	// Stage 2: probe the remote.
	if !s.emit(DetResolving, 0, nil) {
		return
	}

	resp, err := s.probe()
	if err != nil {
		s.emit(DetError, 0, err)
		return
	}

	s.resp = resp
	s.settle()

	// Stage 3: the file name must resolve to a local name; fail before
	// transferring when nothing usable was found.
	if !filepath.IsLocal(s.fileName()) {
		s.emit(DetError, 0, ErrNameUnresolved)
		return
	}

	if !s.emit(DetResolved, 0, nil) {
		return
	}

	// Stage 4+5: inspect local files and decide the action.
	act, offset, err := s.decide()
	if err != nil {
		s.emit(DetError, 0, err)
		return
	}

	switch act {
	case actionUpToDate:
		s.emit(DetValidFileExists, offset, nil)
		return
	case actionExistsUnverified:
		s.emit(DetExistsUnverified, offset, nil)
		return
	}

	s.downloaded.Store(offset)

	// Stage 6: transfer.
	if offset == 0 {
		if !s.emit(DetStarting, 0, nil) {
			return
		}
	} else {
		if !s.emit(DetResuming, offset, nil) {
			return
		}
	}

	stop, err := s.transfer(offset)
	if err != nil {
		s.emit(DetError, s.downloaded.Load(), err)
		return
	}

	if stop {
		return
	}

	// Stage 7: verify size.
	if err := verifySize(s.tempPath(), s.resp.Size); err != nil {
		s.emit(DetError, s.downloaded.Load(), err)
		return
	}

	// Stage 8: finalize.
	if err := s.finalize(); err != nil {
		s.emit(DetError, s.downloaded.Load(), err)
		return
	}

	downloaded := s.resp.Size
	if downloaded < 0 {
		st, err := os.Stat(s.finalPath())
		if err != nil {
			s.emit(DetError, s.downloaded.Load(), fmt.Errorf("drip: cannot stat final file: %w", err))
			return
		}

		downloaded = st.Size()
	}

	s.emit(DetCompleted, downloaded, nil)
}

// probe sends the zero-byte-range GET (stage 2 of downloadOne()) and records what
// the remote taught us in a DownloadResponse, plus the suggested file name on
// the run state.
func (s *runState) probe() (*DownloadResponse, error) {

	httpReq, err := http.NewRequestWithContext(s.guardCtx(), http.MethodGet, s.req.Url, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("drip: cannot build probe request: %w", err)
	}

	httpReq.Header.Set("Range", "bytes=0-0")
	httpReq.Header.Set("Accept-Encoding", "identity")

	resp, err := s.client.Do(httpReq)
	if err != nil {
		if s.ctx.Err() != nil {
			return nil, ErrCancelled
		}

		return nil, fmt.Errorf("drip: probe request failed: %w", err)
	}

	defer resp.Body.Close() // read-only body; nothing to return.

	out := &DownloadResponse{Size: -1, Url: resp.Request.URL.String()}

	switch resp.StatusCode {
	case http.StatusOK:
		out.Size = resp.ContentLength // -1 when unknown
		collectValidators(resp, out)
	case http.StatusPartialContent:
		out.rangeSupported = true
		if total, ok := contentRangeTotal(resp.Header.Get("Content-Range")); ok {
			out.Size = total
		}
		collectValidators(resp, out)
	case http.StatusRequestedRangeNotSatisfiable:
		// 416 with Content-Range bytes */N: N=0 means an empty file,
		// N>0 means a known size without range support.
		total, ok := contentRangeTotal(resp.Header.Get("Content-Range"))
		if !ok {
			return nil, fmt.Errorf("%w: 416 response with malformed Content-Range %q", ErrBadRange, resp.Header.Get("Content-Range"))
		}

		out.Size = total
		collectValidators(resp, out)
	default:
		return nil, fmt.Errorf("%w: %s", ErrHttpStatus, resp.Status)
	}

	s.suggested = suggestedName(resp.Header, resp.Request.URL)

	return out, nil
}

// decide applies the stage 4+5 decision table, top-down, first match wins.
// It stats the local files inline (stage 4) instead of collecting them into
// a struct, and returns the action plus the byte count downloadOne reports:
// the resume offset for actionResume, the file size for the terminal actions,
// 0 for actionFresh. With SizeOnlyValidation a size match alone makes an
// existing final file up to date. A stale partial alongside an up-to-date
// final file is removed here.
func (s *runState) decide() (action, int64, error) {

	if s.req.Force {
		return actionFresh, 0, nil
	}

	var finalExists bool
	var finalSize int64
	var finalMtime time.Time

	if st, err := os.Stat(s.finalPath()); err == nil {
		finalExists = true
		finalSize = st.Size()
		finalMtime = st.ModTime()
	} else if !errors.Is(err, os.ErrNotExist) {
		return actionFresh, 0, fmt.Errorf("drip: cannot stat final file: %w", err)
	}

	var tempExists bool
	var tempSize int64

	if st, err := os.Stat(s.tempPath()); err == nil {
		tempExists = true
		tempSize = st.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return actionFresh, 0, fmt.Errorf("drip: cannot stat partial file: %w", err)
	}

	var state finalState

	if finalExists {
		// With SizeOnlyValidation a size match is sufficient evidence of
		// identity, so the validator checks are skipped.
		upToDate := s.sizeOnlyValidation && s.resp.Size >= 0 && finalSize == s.resp.Size

		if !upToDate {
			state = finalClassify(s.req.Etag, s.req.LastModified, s.resp, finalSize, finalMtime)
			upToDate = state == finalUpToDate
		}

		if upToDate {
			if tempExists {
				if err := os.Remove(s.tempPath()); err != nil {
					return actionFresh, 0, fmt.Errorf("drip: cannot remove stale partial: %w", err)
				}
			}

			return actionUpToDate, finalSize, nil
		}
	}

	if tempExists {
		if partialResumable(s.req.Etag, s.req.LastModified, s.resp, tempSize) {
			return actionResume, tempSize, nil
		}

		return actionFresh, 0, nil
	}

	if finalExists && state == finalUnverifiable {
		return actionExistsUnverified, finalSize, nil
	}

	return actionFresh, 0, nil
}

// transfer runs stage 6 of downloadOne(): it prepares the partial and streams
// the response into it. downloadOne emits DetStarting/DetResuming before this
// call; DetRestarting is emitted here as the transfer progresses. Failures are
// returned as errors for downloadOne to emit. It reports stop when the
// consumer ended the sequence early; in that case no error is returned and the
// partial is kept.
func (s *runState) transfer(offset int64) (bool, error) {

	// The partial is already complete: verify and finalize as-is.
	// offset == 0 with size 0 covers fresh empty downloads; the empty
	// partial must exist for stage 7 and the rename.
	if offset == s.resp.Size {
		if offset == 0 {
			f, err := os.Create(s.tempPath())
			if err != nil {
				return false, fmt.Errorf("drip: cannot create partial file: %w", err)
			}

			if err := f.Close(); err != nil {
				return false, fmt.Errorf("drip: cannot close partial file: %w", err)
			}
		}

		return false, nil
	}

	temp, err := s.openTemp(offset)
	if err != nil {
		return false, fmt.Errorf("drip: cannot open partial file: %w", err)
	}

	return s.transferWithTemp(offset, temp)
}

// transferWithTemp runs the request, reconcile and stream phases of stage 6.
// The body is streamed with a single io.Copy through a counting writer, so
// the download's byte counter advances on every write, not per block.
// Failures are returned as errors for downloadOne to emit; the only event it
// emits itself is DetRestarting. The partial file is closed on every path: on
// an early break the close error is dropped because the consumer is gone and
// nothing can be reported (contract); otherwise close errors are joined into
// the returned error.
func (s *runState) transferWithTemp(offset int64, temp *os.File) (stop bool, err error) {

	defer func() {
		cerr := temp.Close()
		if cerr == nil || stop {
			// The consumer ended the sequence early; nothing can be
			// reported, so the close error is dropped by contract.
			return
		}

		err = errors.Join(err, fmt.Errorf("drip: cannot close partial file: %w", cerr))
	}()

	httpReq, err := http.NewRequestWithContext(s.guardCtx(), http.MethodGet, s.req.Url, http.NoBody)
	if err != nil {
		return false, fmt.Errorf("drip: cannot build transfer request: %w", err)
	}

	httpReq.Header.Set("Accept-Encoding", "identity")

	if offset > 0 {
		httpReq.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))

		if ir := ifRangeValue(s.req.Etag, s.req.LastModified, s.resp); ir != "" {
			httpReq.Header.Set("If-Range", ir)
		}
	}

	resp, err := s.client.Do(httpReq)
	if err != nil {
		if s.ctx.Err() != nil {
			return false, ErrCancelled
		}

		return false, fmt.Errorf("drip: transfer request failed: %w", err)
	}

	defer resp.Body.Close() // read-only body; nothing to return.

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return false, fmt.Errorf("%w: %s", ErrHttpStatus, resp.Status)
	}

	switch resp.StatusCode {
	case http.StatusPartialContent:
		start, ok := contentRangeStart(resp.Header.Get("Content-Range"))
		if !ok || start != offset {
			err := fmt.Errorf("%w: 206 Content-Range start %d (ok %v), want %d", ErrBadRange, start, ok, offset)
			if rerr := os.Remove(s.tempPath()); rerr != nil {
				err = errors.Join(err, fmt.Errorf("drip: cannot remove partial: %w", rerr))
			}

			return false, err
		}

		// 206 at the requested offset: append to the partial.
	case http.StatusOK:
		// The server is sending the whole file: restart from zero.
		if err := temp.Truncate(0); err != nil {
			return false, fmt.Errorf("drip: cannot truncate partial file: %w", err)
		}

		if offset > 0 {
			// Only a resumed download actually restarts; a fresh one
			// gets the ordinary 200 with nothing to reconcile.
			offset = 0
			s.downloaded.Store(0)
			s.resp = refreshFacts(s.resp, resp)

			if !s.emit(DetRestarting, 0, nil) {
				return true, nil
			}
		}
	}

	if _, err := io.Copy(countingWriter{w: temp, n: &s.downloaded}, resp.Body); err != nil {
		if s.ctx.Err() != nil {
			return false, ErrCancelled
		}

		return false, fmt.Errorf("drip: transfer failed: %w", err)
	}

	if err := temp.Sync(); err != nil {
		return false, fmt.Errorf("drip: cannot sync partial file: %w", err)
	}

	return false, nil
}

// countingWriter counts the bytes written to the wrapped writer into n.
// transferWithTemp streams the body through it with io.Copy, so the
// download's byte counter advances on every write: progress reflects bytes
// on disk even while the body is still streaming or the connection stalls.
type countingWriter struct {
	w io.Writer
	n *atomic.Int64
}

func (c countingWriter) Write(p []byte) (int, error) {

	n, err := c.w.Write(p)
	c.n.Add(int64(n))

	return n, err
}

// openTemp opens the partial for writing: create or truncate at offset 0,
// append when resuming.
func (s *runState) openTemp(offset int64) (*os.File, error) {
	if offset > 0 {
		return os.OpenFile(s.tempPath(), os.O_WRONLY|os.O_APPEND|os.O_CREATE, fileMode)
	}

	return os.OpenFile(s.tempPath(), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fileMode)
}

// finalize renames the partial to its final path and sets the file's mtime
// from the server's Last-Modified (stage 8 of downloadOne()).
func (s *runState) finalize() error {

	if err := os.Rename(s.tempPath(), s.finalPath()); err != nil {
		return fmt.Errorf("drip: cannot rename partial to final file: %w", err)
	}

	if !s.resp.LastModified.IsZero() {
		// Setting mtime never fails the run (PRD Stage 8), even though the
		// server-date freshness check (D) depends on it. The error is
		// dropped by contract.
		_ = os.Chtimes(s.finalPath(), s.resp.LastModified, s.resp.LastModified)
	}

	return nil
}

// clientFor returns the HTTP client for a run. When req.Client is nil the
// process-wide default is used. Otherwise the caller's client is shallow-copied
// and its Transport wrapped with redirect hygiene, leaving the caller's client
// object untouched.
func clientFor(req *DownloadRequest) *http.Client {

	if req.Client == nil {
		return defaultClient()
	}

	c := *req.Client
	c.Transport = &hygieneRoundTripper{base: c.Transport}

	return &c
}

// defaultClient is built once per process and shared, so connections are
// reused. Client.Timeout stays 0 because it would also cover reading the
// body, which would kill long but healthy downloads; the caller's ctx bounds
// the whole run instead. MaxConnsPerHost is capped at defaultMaxConnsPerHost
// for per-host politeness.
var defaultClient = sync.OnceValue(func() *http.Client {

	base, ok := http.DefaultTransport.(*http.Transport)

	if !ok {
		// DefaultTransport was replaced with a non-*http.Transport; use it
		// as-is rather than panicking.
		return &http.Client{Transport: &hygieneRoundTripper{base: http.DefaultTransport}}
	}

	t := base.Clone() // keeps Proxy from env, HTTP/2, pooling

	t.DialContext = (&net.Dialer{
		Timeout:   30 * time.Second, // TCP connect
		KeepAlive: 30 * time.Second,
	}).DialContext

	t.TLSHandshakeTimeout = 10 * time.Second
	t.ResponseHeaderTimeout = 30 * time.Second // request sent -> headers received
	t.IdleConnTimeout = 90 * time.Second
	t.ExpectContinueTimeout = 1 * time.Second
	t.MaxConnsPerHost = defaultMaxConnsPerHost

	return &http.Client{Transport: &hygieneRoundTripper{base: t}}
})

// prepareDir resolves and prepares the target directory and parses the request
// URL (stage 1 of downloadOne). Request shape is already validated by
// validateRequestShape, so this only resolves the directory and the parsed URL
// that drives redirect hygiene.
func prepareDir(req *DownloadRequest) (string, *url.URL, error) {

	u, err := url.Parse(req.Url)
	if err != nil {
		return "", nil, fmt.Errorf("%w: cannot parse URL %q: %w", ErrInvalidRequest, req.Url, err)
	}

	dir := req.TargetDir

	if dir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return "", nil, fmt.Errorf("drip: cannot resolve working directory: %w", err)
		}

		dir = wd
	}

	if err := os.MkdirAll(dir, dirMode); err != nil {
		return "", nil, fmt.Errorf("drip: cannot create target directory %q: %w", dir, err)
	}

	if err := checkWritable(dir); err != nil {
		return "", nil, fmt.Errorf("drip: target directory %q is not writable: %w", dir, err)
	}

	return dir, u, nil
}

// checkWritable verifies the directory accepts new files by creating and
// removing a uniquely named probe file.
func checkWritable(dir string) error {

	f, err := os.CreateTemp(dir, writeTestPattern)
	if err != nil {
		return err
	}

	name := f.Name()

	if err := f.Close(); err != nil {
		if rerr := os.Remove(name); rerr != nil {
			return errors.Join(err, rerr)
		}

		return err
	}

	return os.Remove(name)
}

// contentRangeTotal parses the total size from a Content-Range header
// ("bytes 0-0/12345" or "bytes */0"). It reports false when absent or
// malformed. The unit is matched case-sensitively: servers send the
// lowercase "bytes" per convention.
func contentRangeTotal(header string) (int64, bool) {

	var start, end, total int64

	if n, err := fmt.Sscanf(header, "bytes %d-%d/%d", &start, &end, &total); err == nil && n == 3 && start >= 0 && start <= end && end >= 0 {
		return total, true
	}

	if n, err := fmt.Sscanf(header, "bytes */%d", &total); err == nil && n == 1 && total >= 0 {
		return total, true
	}

	return 0, false
}

// contentRangeStart parses the start offset from a Content-Range header
// ("bytes 4096-9999/10000"). It reports false when absent or malformed,
// including the starred "bytes */N" form. The unit is matched
// case-sensitively: servers send the lowercase "bytes" per convention.
func contentRangeStart(header string) (int64, bool) {

	var start, end, total int64

	if n, err := fmt.Sscanf(header, "bytes %d-%d/%d", &start, &end, &total); err == nil && n == 3 && start >= 0 && start <= end && end >= 0 && total >= 0 {
		return start, true
	}

	return 0, false
}

// suggestedName resolves the file name from Content-Disposition, falling
// back to the last segment of the resolved URL path. It returns "" when
// nothing usable is found.
func suggestedName(h http.Header, u *url.URL) string {

	if fn := contentDispositionFilename(h); fn != "" {
		return fn
	}

	// u.Path is already percent-decoded by url.Parse and carries no query.
	p := u.Path

	if p == "" || strings.HasSuffix(p, "/") {
		return ""
	}

	seg := path.Base(p)

	if filepath.IsLocal(seg) {
		return seg
	}

	return ""
}

// contentDispositionFilename extracts a usable filename from a
// Content-Disposition header. An RFC 5987 filename* parameter is decoded
// into the filename key by mime.ParseMediaType. It returns "" when the
// header is malformed or the name is not a local file name.
func contentDispositionFilename(h http.Header) string {

	raw := h.Get("Content-Disposition")

	if strings.TrimSpace(raw) == "" {
		return ""
	}

	_, params, err := mime.ParseMediaType(raw)
	if err != nil {
		return ""
	}

	if fn := params["filename"]; filepath.IsLocal(fn) {
		return fn
	}

	return ""
}

// ifRangeValue returns the If-Range header value for a resume: the caller's
// Etag when the server sent one, else the caller's Last-Modified when the
// server sent one. "" when nothing pairs.
func ifRangeValue(reqEtag string, reqLM time.Time, resp *DownloadResponse) string {
	if reqEtag != "" && resp.Etag != "" {
		return reqEtag
	}

	if !reqLM.IsZero() && !resp.LastModified.IsZero() {
		return reqLM.UTC().Format(http.TimeFormat)
	}

	return ""
}

// callerCheck pairs each validator the caller provided with the server's.
// A pair applies only when both sides have a value; Etags compare as exact
// strings, Last-Modified to the second. It reports whether any pair applied
// and whether all applicable pairs passed.
func callerCheck(reqEtag string, reqLM time.Time, srvEtag string, srvLM time.Time) (applies, passes bool) {

	applies = false
	fails := false

	if reqEtag != "" && srvEtag != "" {
		applies = true
		if reqEtag != srvEtag {
			fails = true
		}
	}

	if !reqLM.IsZero() && !srvLM.IsZero() {
		applies = true
		if !reqLM.Truncate(time.Second).Equal(srvLM.Truncate(time.Second)) {
			fails = true
		}
	}

	if !applies {
		return false, false
	}

	return true, !fails
}

// finalClassify classifies an existing final file. Up to date requires an
// identity check (C, or D when C does not apply) to pass, plus S when it
// applies; size alone is not evidence of identity (question #27). Any
// applicable failure is stale; with no identity check applying the file is
// unverifiable.
func finalClassify(reqEtag string, reqLM time.Time, resp *DownloadResponse, finalSize int64, finalMtime time.Time) finalState {

	cApplies, cPasses := callerCheck(reqEtag, reqLM, resp.Etag, resp.LastModified)
	dApplies := !cApplies && !resp.LastModified.IsZero()
	dPasses := dApplies && finalMtime.Truncate(time.Second).Equal(resp.LastModified.Truncate(time.Second))
	sApplies := resp.Size >= 0
	sFails := sApplies && finalSize != resp.Size

	identityPasses := (cApplies && cPasses) || (dApplies && dPasses)
	identityFails := (cApplies && !cPasses) || (dApplies && !dPasses)

	switch {
	case identityFails || sFails:
		return finalStale
	case identityPasses && !sFails:
		return finalUpToDate
	default:
		return finalUnverifiable
	}
}

// partialResumable reports whether an existing partial can be resumed.
// Resume requires a caller-supplied validator that pairs with a server
// validator (C applies and passes); without one an interrupted download
// restarts from zero, because resuming unverified bytes risks silent
// corruption when a same-size content change went unseen.
func partialResumable(reqEtag string, reqLM time.Time, resp *DownloadResponse, tempSize int64) bool {
	applies, passes := callerCheck(reqEtag, reqLM, resp.Etag, resp.LastModified)
	return applies && passes && resp.rangeSupported && resp.Size >= 0 && tempSize <= resp.Size
}

// verifySize checks the partial's size against the known remote size
// (stage 7 of downloadOne()). An unknown remote size skips the check. A mismatch
// deletes the partial; a removal failure is joined into the error so
// cleanup failures are not silently dropped.
func verifySize(tempPath string, remoteSize int64) error {

	if remoteSize < 0 {
		return nil
	}

	st, err := os.Stat(tempPath)
	if err != nil {
		return fmt.Errorf("drip: cannot stat partial file: %w", err)
	}

	if st.Size() != remoteSize {
		err := fmt.Errorf("%w: got %d bytes, want %d", ErrSizeMismatch, st.Size(), remoteSize)
		if rerr := os.Remove(tempPath); rerr != nil {
			err = errors.Join(err, fmt.Errorf("drip: cannot remove partial: %w", rerr))
		}

		return err
	}

	return nil
}
