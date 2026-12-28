package drip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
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

const (
	// sizeUnsettled marks a download whose remote size has not settled yet;
	// the batch aggregate stays indeterminate while any download holds it.
	sizeUnsettled int64 = -2
	// sizeUnknown marks a download that settled without a known size; it
	// contributes 0 to the batch aggregate.
	sizeUnknown int64 = -1
)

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

// checkRedirect returns an http.Client.CheckRedirect enforcing drip's redirect
// hygiene on top of an optional caller policy: https-to-http downgrades are
// refused, caller-supplied headers are stripped when a hop leaves the initial
// host, and — when the caller supplied no policy — the default ten-redirect
// cap applies. via[0] is the initial request; its scheme and host anchor both
// checks.
func checkRedirect(custom http.Header, next func(*http.Request, []*http.Request) error) func(*http.Request, []*http.Request) error {

	return func(req *http.Request, via []*http.Request) error {

		if via[0].URL.Scheme == "https" && req.URL.Scheme == "http" {
			return fmt.Errorf("%w to %q", ErrInsecureDowngrade, req.URL.String())
		}

		if req.URL.Host != via[0].URL.Host {
			for k := range custom {
				req.Header.Del(k)
			}
		}

		if next != nil {
			return next(req, via)
		}

		if len(via) >= 10 {
			return errors.New("drip: stopped after 10 redirects")
		}

		return nil
	}
}

// setCallerHeaders copies the caller's custom headers onto req. drip sets them
// on every request it makes; net/http forwards them across same-host hops and
// checkRedirect strips them when a hop leaves the initial host.
func setCallerHeaders(req *http.Request, custom http.Header) {

	for k, vs := range custom {
		for _, v := range vs {
			req.Header.Set(k, v)
		}
	}
}

// runState holds the mutable state of one download within a batch.
type runState struct {
	ctx                context.Context
	req                *DownloadRequest
	client             *http.Client
	resp               *DownloadResponse
	probeBody          io.ReadCloser
	suggested          string
	downloaded         atomic.Int64
	size               atomic.Int64
	root               *os.Root
	dir                string
	index              int
	sizeOnlyValidation bool
	claims             *targetClaims
	send               func(DownloadEvent) bool
}

// targetClaims records which target files a batch has claimed so two
// downloads resolving to the same file are detected instead of racing. It is
// safe for concurrent use.
type targetClaims struct {
	mu sync.Mutex
	m  map[string]int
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

// claimTarget claims this download's resolved target file for the batch, so a
// second download resolving to the same file is reported instead of racing
// it. It reports false when the file is already claimed.
func (s *runState) claimTarget() bool {

	// Fold case unconditionally so a case-insensitive match is the
	// default; on case-sensitive systems a.bin vs A.bin is a false
	// conflict (accepted).
	key := filepath.Join(s.dir, s.fileName())
	key = strings.ToLower(key)

	s.claims.mu.Lock()
	defer s.claims.mu.Unlock()

	if _, taken := s.claims.m[key]; taken {
		return false
	}

	s.claims.m[key] = s.index

	return true
}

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

// end stores n as both the size and the downloaded count and emits typ as
// the download's terminal event, so the batch aggregate and the downloaded
// total agree once every download has ended.
func (s *runState) end(typ DownloadEventType, n int64, err error) {
	s.size.Store(n)
	s.downloaded.Store(n)

	s.emit(typ, n, err)
}

// fail reports err as the download's terminal event and settles the size to
// the bytes downloaded so far, so the batch aggregate counts only what
// actually arrived for a failed download.
func (s *runState) fail(err error) {
	slog.Debug("drip: failed", "url", s.req.Url, "err", err)
	s.end(DetError, s.downloaded.Load(), err)
}

// downloadOne executes the eight stages of one download within a batch.
func (s *runState) downloadOne() {

	// Stage 1: prepare the directory and open it as the run's root.
	root, dir, err := prepareRoot(s.req)
	if err != nil {
		s.fail(err)
		return
	}

	defer root.Close()

	s.root = root
	s.dir = dir
	s.client = clientFor(s.req)

	// Stage 2: probe the remote.
	if !s.emit(DetResolving, 0, nil) {
		return
	}

	resp, err := s.probe()
	if err != nil {
		s.fail(err)
		return
	}

	// The probe may have left the 200 body open for transfer to stream
	// (the server ignored the Range header). It only does so on success,
	// so registering here closes it on every path that does not consume it.
	defer func() {
		if s.probeBody != nil {
			s.probeBody.Close() // read-only body; nothing to check.
		}
	}()

	s.resp = resp
	s.size.Store(s.totalBytes())
	slog.Debug("drip: probe", "url", s.req.Url, "size", resp.Size, "range", resp.rangeSupported)

	// Stage 3: the file name must resolve to a bare local name; fail before
	// transferring when nothing usable was found.
	if fn := s.fileName(); !isBareName(fn) {
		s.fail(ErrNameUnresolved)
		return
	}

	// Claim the resolved target so a second download in the batch that
	// resolves to the same file is reported instead of racing it.
	if !s.claimTarget() {
		s.fail(ErrTargetConflict)
		return
	}

	if !s.emit(DetResolved, 0, nil) {
		return
	}

	// Stage 4+5: inspect local files and decide the action.
	act, offset, err := s.decide()
	if err != nil {
		s.fail(err)
		return
	}

	switch act {
	case actionUpToDate:
		// The file is already complete: count its size as downloaded so
		// the batch totals agree once every download has ended.
		slog.Debug("drip: valid file exists", "url", s.req.Url, "size", offset)
		s.end(DetValidFileExists, offset, nil)
		return
	case actionExistsUnverified:
		slog.Debug("drip: exists unverified", "url", s.req.Url, "size", offset)
		s.end(DetExistsUnverified, offset, nil)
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
		s.fail(err)
		return
	}

	if stop {
		return
	}

	// Stage 7: verify size.
	if err := s.verifySize(s.resp.Size); err != nil {
		s.fail(err)
		return
	}

	// Stage 8: finalize.
	if err := s.finalize(); err != nil {
		s.fail(err)
		return
	}

	downloaded := s.resp.Size
	if downloaded < 0 {
		st, err := s.root.Stat(s.fileName())
		if err != nil {
			s.fail(fmt.Errorf("drip: cannot stat final file: %w", err))
			return
		}

		downloaded = st.Size()
	}

	slog.Debug("drip: completed", "url", s.req.Url, "size", downloaded)
	s.end(DetCompleted, downloaded, nil)
}

// probe sends the zero-byte-range GET (stage 2 of downloadOne()) and records what
// the remote taught us in a DownloadResponse, plus the suggested file name on
// the run state.
func (s *runState) probe() (*DownloadResponse, error) {

	httpReq, err := http.NewRequestWithContext(s.ctx, http.MethodGet, s.req.Url, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("drip: cannot build probe request: %w", err)
	}

	setCallerHeaders(httpReq, s.req.Header)

	httpReq.Header.Set("Range", "bytes=0-0")
	httpReq.Header.Set("Accept-Encoding", "identity")

	resp, err := s.client.Do(httpReq)
	if err != nil {
		if s.ctx.Err() != nil {
			return nil, ErrCancelled
		}

		return nil, fmt.Errorf("drip: probe request failed: %w", err)
	}

	out := &DownloadResponse{Size: -1, Url: resp.Request.URL.String()}

	if resp.StatusCode == http.StatusOK {
		// The server ignored the Range header: the body is the whole
		// file. Transfer streams it instead of issuing a second request;
		// downloadOne closes it on every path that does not consume it.
		s.probeBody = resp.Body
	} else {
		defer resp.Body.Close() // read-only body; nothing to return.
	}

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

	if st, err := s.root.Stat(s.fileName()); err == nil {
		finalExists = true
		finalSize = st.Size()
		finalMtime = st.ModTime()
	} else if !errors.Is(err, os.ErrNotExist) {
		return actionFresh, 0, fmt.Errorf("drip: cannot stat final file: %w", err)
	}

	var tempExists bool
	var tempSize int64

	if st, err := s.root.Stat(s.fileName() + partialExt); err == nil {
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
				if err := s.root.Remove(s.fileName() + partialExt); err != nil {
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
//
// The body is streamed with a single io.Copy through a counting writer, so
// the download's byte counter advances on every write, not per block. The
// partial is synced and closed on every path so a retained partial is always
// flushed. If the sync or close fails the partial may hold unflushed bytes,
// so it is removed instead of being left for a later run to resume from;
// that failure is reported unless the consumer already left the sequence, in
// which case nothing can be reported.
func (s *runState) transfer(offset int64) (stop bool, err error) {

	// The partial is already complete: verify and finalize as-is.
	// offset == 0 with size 0 covers fresh empty downloads; the empty
	// partial must exist for stage 7 and the rename.
	if offset == s.resp.Size {
		if offset == 0 {
			f, err := s.root.Create(s.fileName() + partialExt)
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

	// dropPartial marks the partial for removal even when Sync and Close
	// succeed: the bad-range path sets it because the partial holds bytes
	// from the wrong offset. Removal happens after the close so it also
	// works on Windows, where removing an open file fails.
	dropPartial := false

	defer func() {
		serr := temp.Sync()

		cerr := temp.Close()

		if serr == nil && cerr == nil && !dropPartial {
			return
		}

		// Sync or close failed, or the partial must go: remove it so a
		// later run cannot resume from unflushed or wrong-offset bytes,
		// then report unless the consumer already left the sequence.
		werr := errors.Join(serr, cerr)

		if rerr := s.root.Remove(s.fileName() + partialExt); rerr != nil {
			werr = errors.Join(werr, fmt.Errorf("drip: cannot remove partial: %w", rerr))
		}

		if !stop {
			err = errors.Join(err, werr)
		}
	}()

	// The probe may already have fetched the whole file (the server
	// ignored the Range header): stream that body into the partial.
	// Otherwise issue the transfer request. A 200 probe implies a fresh
	// download — partialResumable requires range support — so the offset
	// is 0 and the probe body is only ever used there.
	body := s.probeBody

	if body == nil {
		httpReq, err := http.NewRequestWithContext(s.ctx, http.MethodGet, s.req.Url, http.NoBody)
		if err != nil {
			return false, fmt.Errorf("drip: cannot build transfer request: %w", err)
		}

		setCallerHeaders(httpReq, s.req.Header)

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

		switch resp.StatusCode {
		case http.StatusPartialContent:
			start, ok := contentRangeStart(resp.Header.Get("Content-Range"))
			if !ok || start != offset {
				// The partial holds bytes from the wrong offset: flag it for
				// removal in the deferred cleanup, after the close.
				dropPartial = true

				return false, fmt.Errorf("%w: 206 Content-Range start %d (ok %v), want %d", ErrBadRange, start, ok, offset)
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

				// The refreshed size feeds the batch aggregate.
				s.size.Store(s.totalBytes())

				slog.Debug("drip: restart", "url", s.req.Url, "size", s.resp.Size)
				if !s.emit(DetRestarting, 0, nil) {
					return true, nil
				}
			}
		default:
			return false, fmt.Errorf("%w: %s", ErrHttpStatus, resp.Status)
		}

		body = resp.Body
	}

	if _, err := io.Copy(countingWriter{w: temp, n: &s.downloaded}, body); err != nil {
		if s.ctx.Err() != nil {
			return false, ErrCancelled
		}

		return false, fmt.Errorf("drip: transfer failed: %w", err)
	}

	return false, nil
}

// countingWriter counts the bytes written to the wrapped writer into n.
// transfer streams the body through it with io.Copy, so the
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
		return s.root.OpenFile(s.fileName()+partialExt, os.O_WRONLY|os.O_APPEND|os.O_CREATE, fileMode)
	}

	return s.root.OpenFile(s.fileName()+partialExt, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fileMode)
}

// finalize renames the partial to its final path and sets the file's mtime
// from the server's Last-Modified (stage 8 of downloadOne()).
func (s *runState) finalize() error {

	if err := s.root.Rename(s.fileName()+partialExt, s.fileName()); err != nil {
		return fmt.Errorf("drip: cannot rename partial to final file: %w", err)
	}

	if !s.resp.LastModified.IsZero() {
		if err := s.root.Chtimes(s.fileName(), s.resp.LastModified, s.resp.LastModified); err != nil {
			return fmt.Errorf("drip: cannot set modification time: %w", err)
		}
	}

	return nil
}

// clientFor returns the HTTP client for a run. The base is the process-wide
// default when req.Client is nil, otherwise the caller's client. Either way a
// shallow copy is made — the Transport (and CookieJar) is shared, so
// connections stay pooled — and its CheckRedirect is wrapped with drip's
// redirect hygiene, leaving the original client object untouched.
func clientFor(req *DownloadRequest) *http.Client {

	base := defaultClient()

	if req.Client != nil {
		base = req.Client
	}

	c := *base

	c.CheckRedirect = checkRedirect(req.Header, c.CheckRedirect)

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
		return &http.Client{Transport: http.DefaultTransport}
	}

	t := base.Clone() // keeps Proxy from env, HTTP/2, dial, pooling, timeouts

	t.ResponseHeaderTimeout = 30 * time.Second // request sent -> headers received
	t.MaxConnsPerHost = defaultMaxConnsPerHost

	return &http.Client{Transport: t}
})

// prepareRoot resolves the target directory (stage 1 of downloadOne), creates
// it when missing, and opens it as an os.Root through which every later file
// operation runs. It also returns the resolved directory, which seeds the
// batch's target-claim key. Request shape is already validated by
// validateRequestShape.
func prepareRoot(req *DownloadRequest) (*os.Root, string, error) {

	dir := req.TargetDir

	if dir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, "", fmt.Errorf("drip: cannot resolve working directory: %w", err)
		}

		dir = wd
	}

	// An absolute directory makes the claim key and the error messages
	// agree no matter how the caller spelled TargetDir.
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, "", fmt.Errorf("drip: cannot resolve target directory %q: %w", dir, err)
	}

	dir = absDir

	if err := os.MkdirAll(dir, dirMode); err != nil {
		return nil, "", fmt.Errorf("drip: cannot create target directory %q: %w", dir, err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, "", fmt.Errorf("drip: cannot open target directory %q: %w", dir, err)
	}

	return root, dir, nil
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

// isBareName reports whether fn is a bare local file name: a single entry
// (fn == filepath.Base(fn)), valid as a local name on this platform, and not
// ".". Suggested names are stripped to their base first (RFC 6266);
// caller-supplied names are rejected when the gate fails.
func isBareName(fn string) bool {
	return fn == filepath.Base(fn) && filepath.IsLocal(fn) && fn != "."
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

	if isBareName(seg) {
		return seg
	}

	return ""
}

// contentDispositionFilename extracts a usable filename from a
// Content-Disposition header. An RFC 5987 filename* parameter is decoded
// into the filename key by mime.ParseMediaType. Path parts are dropped
// (RFC 6266); the result is "" when the header is malformed or no bare
// local name remains.
func contentDispositionFilename(h http.Header) string {

	raw := h.Get("Content-Disposition")

	if strings.TrimSpace(raw) == "" {
		return ""
	}

	_, params, err := mime.ParseMediaType(raw)
	if err != nil {
		return ""
	}

	// Drop any path parts (RFC 6266), then require a bare local name.
	if fn := filepath.Base(params["filename"]); isBareName(fn) {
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

	etagApplies := reqEtag != "" && srvEtag != ""
	lmApplies := !reqLM.IsZero() && !srvLM.IsZero()

	if !etagApplies && !lmApplies {
		return false, false
	}

	etagPasses := !etagApplies || reqEtag == srvEtag
	lmPasses := !lmApplies || reqLM.Truncate(time.Second).Equal(srvLM.Truncate(time.Second))

	return true, etagPasses && lmPasses
}

// finalClassify classifies an existing final file. Up to date requires an
// identity check (C, or D when C does not apply) to pass, plus S when it
// applies; size alone is not evidence of identity (question #27). Any
// applicable failure is stale; with no identity check applying the file is
// unverifiable.
func finalClassify(reqEtag string, reqLM time.Time, resp *DownloadResponse, finalSize int64, finalMtime time.Time) finalState {

	cApplies, cPasses := callerCheck(reqEtag, reqLM, resp.Etag, resp.LastModified)

	sizeMismatch := resp.Size >= 0 && finalSize != resp.Size

	// C applies: the caller's Etag is the identity check.
	if cApplies {
		if !cPasses || sizeMismatch {
			return finalStale
		}
		return finalUpToDate
	}

	// D applies only when C does not: Last-Modified is the identity check.
	if !resp.LastModified.IsZero() {
		mtimeMatch := finalMtime.Truncate(time.Second).Equal(resp.LastModified.Truncate(time.Second))
		if !mtimeMatch || sizeMismatch {
			return finalStale
		}
		return finalUpToDate
	}

	// No identity check applies: a size mismatch is still stale, otherwise
	// the file is unverifiable because size alone is not evidence of identity.
	if sizeMismatch {
		return finalStale
	}

	return finalUnverifiable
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
func (s *runState) verifySize(remoteSize int64) error {

	if remoteSize < 0 {
		return nil
	}

	st, err := s.root.Stat(s.fileName() + partialExt)
	if err != nil {
		return fmt.Errorf("drip: cannot stat partial file: %w", err)
	}

	if st.Size() != remoteSize {
		err := fmt.Errorf("%w: got %d bytes, want %d", ErrSizeMismatch, st.Size(), remoteSize)
		if rerr := s.root.Remove(s.fileName() + partialExt); rerr != nil {
			err = errors.Join(err, fmt.Errorf("drip: cannot remove partial: %w", rerr))
		}

		return err
	}

	return nil
}
