// Package drip downloads files over HTTP(S) with resumable partials.
//
// Download takes a batch of [DownloadRequest]s and returns a sequence of
// [DownloadEvent]s for the whole batch. A single download is a batch of one
// and runs through the same code path. Every download ends its part of the
// sequence with exactly one terminal event: DetCompleted, DetValidFileExists,
// DetExistsUnverified or DetError. Nothing is emitted for a download after its
// terminal event.
//
// Each event carries the Index of the download it belongs to in the reqs
// slice. The lone exception is DetDownloading: it is a batch-aggregate
// progress event (Index -1, no Request) emitted every EventsEvery,
// reporting the total bytes downloaded across all downloads. Its TotalBytes is
// the summed remote size once every download has settled its size, and -1
// (indeterminate, like a browser showing bytes-only progress) while any size is
// still unsettled; a download that settles with an unknown size contributes 0.
//
// # State contract
//
// The partial file <name>.download holds only the payload; drip stores no
// metadata. The caller keeps Response.Etag and Response.LastModified from the
// last event with a non-nil Response (including Error events) and passes them
// back in the next DownloadRequest to enable safe resume.
//
// # Resume contract
//
// A partial resumes only when the caller supplied a validator (Etag or
// Last-Modified) that pairs with the server's current one. Without a
// validator an interrupted download restarts from zero: resuming unverified
// bytes risks silent corruption when a same-size content change went unseen.
// SizeOnlyValidation deliberately does not relax this: it applies to the
// final-file check only, and an interrupted partial is weaker evidence than
// a completed file's size.
//
// # Redirect hygiene
//
// Caller-supplied Header values are sent only to the URL's initial host; they
// are never forwarded across hosts on redirects. https-to-http downgrades are
// refused. drip's own headers (Range, If-Range, Accept-Encoding) are sent on
// every hop.
//
// # Errors
//
// Terminal DetError events carry errors defined in errors.go. Branch on the
// sentinels with errors.Is: ErrInvalidRequest, ErrHttpStatus, ErrBadRange,
// ErrSizeMismatch, ErrCancelled, ErrNameUnresolved, ErrInsecureDowngrade
// and ErrTargetConflict. Filesystem and transport errors are wrapped with
// %w rather than flattened, so their causes stay matchable — os.ErrNotExist,
// fs.ErrPermission and net.Error timeouts work alongside the sentinels.
// Every message carries the "drip: " prefix.
//
// # Concurrency
//
// Download runs the batch's downloads concurrently, bounded by MaxDownloads
// (default max(1, min(4, GOMAXPROCS/2)), capped at 8). The batch shares one
// context: cancelling it, or breaking out of the event loop, stops every
// download. A failing download does not affect the others; each reports its
// own DetError. Concurrent runs on the same target are not supported; callers
// must serialize them.
//
// The library prints nothing and reports all state through events and errors.
package drip

import (
	"context"
	"iter"
	"runtime"
	"sync"
	"time"
)

const (
	// maxConcurrentDownloads is the upper bound a MaxDownloads override is
	// clamped to.
	maxConcurrentDownloads = 8
	// defaultEventsEvery is the default interval between batch-aggregate
	// DetDownloading progress events.
	defaultEventsEvery = time.Second
)

// DownloadOption configures a Download batch. Options are applied in order.
type DownloadOption func(*downloadConfig)

// downloadConfig is the resolved batch configuration.
type downloadConfig struct {
	maxDownloads       int
	eventsEvery        time.Duration
	sizeOnlyValidation bool
	fs                 *fsOps
}

// MaxDownloads caps how many downloads run at the same time. Values outside
// [1, 8] are clamped into that range. The default is
// max(1, min(4, runtime.GOMAXPROCS(0)/2)).
func MaxDownloads(n int) DownloadOption {
	return func(c *downloadConfig) { c.maxDownloads = n }
}

// EventsEvery sets how often the batch-aggregate DetDownloading
// progress event is emitted. The argument is a time.Duration (for example
// time.Second); the default is one second.
func EventsEvery(d time.Duration) DownloadOption {
	return func(c *downloadConfig) { c.eventsEvery = d }
}

// SizeOnlyValidation treats an existing final file whose size matches the
// remote size as up to date, without requiring a validator (Etag or
// Last-Modified). Without it, size alone is not evidence of identity and such
// a file is reported DetExistsUnverified.
func SizeOnlyValidation() DownloadOption {
	return func(c *downloadConfig) { c.sizeOnlyValidation = true }
}

// withFSOps injects filesystem operation seams for failure-injection tests.
// It is unexported: production code never replaces the real operations.
func withFSOps(ops fsOps) DownloadOption {
	return func(c *downloadConfig) { c.fs = &ops }
}

// totalBytes sums the batch-aggregate TotalBytes over the run states: the
// summed remote size once every download has settled, and -1 (indeterminate)
// while any size is still unsettled. A download that settles with an unknown
// size contributes 0.
func totalBytes(runStates []*runState) int64 {

	total := int64(0)

	for _, rs := range runStates {
		size := rs.size.Load()

		if size == sizeUnsettled {
			return -1
		}

		if size >= 0 {
			total += size
		}
	}

	return total
}

// Download returns a sequence of events for a batch download of reqs.
//
// The batch is lazy: work starts when the caller ranges over the sequence, and
// ranging again starts a fresh batch. Each request is copied once at the start
// of the batch; every event of a download points at its copy, so changing the
// caller's requests mid-run has no effect.
//
// The batch shares one context derived from ctx. If the consumer breaks out of
// the loop, or ctx is done, every download stops there: connections are closed
// and partial files are kept for a later resume. A download that fails emits
// its own DetError and does not affect the others.
func Download(ctx context.Context, reqs []DownloadRequest, opts ...DownloadOption) iter.Seq[DownloadEvent] {
	return func(yield func(DownloadEvent) bool) {

		cfg := &downloadConfig{
			maxDownloads: defaultConcurrency(),
			eventsEvery:  defaultEventsEvery,
		}

		for _, opt := range opts {
			opt(cfg)
		}

		cfg.maxDownloads = max(min(cfg.maxDownloads, maxConcurrentDownloads), 1)

		// Copy each request once; every event of a download points at its
		// copy. A shallow copy suffices: drip only reads header values, and
		// the caller's later mutations (Set, Add, Del) never alter the
		// slices captured here.
		reqCopies := make([]DownloadRequest, len(reqs))

		for i := range reqs {
			reqCopies[i] = reqs[i]
			reqCopies[i].Header = reqs[i].Header.Clone()
		}

		// Report shape-invalid requests up front, before any download is
		// launched, so they consume no concurrency slot.
		validIdx := make([]int, 0, len(reqCopies))

		for i := range reqCopies {

			if err := validateRequestShape(&reqCopies[i]); err != nil {
				if !yield(DownloadEvent{
					Index:      i,
					Request:    &reqCopies[i],
					Type:       DetError,
					TotalBytes: -1,
					Error:      err,
				}) {
					return // consumer broke during up-front validation
				}

				continue
			}

			validIdx = append(validIdx, i)
		}

		numValid := len(validIdx)

		if numValid == 0 {
			return // every request was invalid; nothing to run
		}

		// The batch runs under a cancellable context so a consumer break
		// stops every download. Cleanup cancels first, then waits for
		// every download goroutine, so the sequence never returns while a
		// download is still running.
		var wg sync.WaitGroup
		runCtx, cancel := context.WithCancel(ctx)
		defer func() {
			cancel()
			wg.Wait()
		}()

		events := make(chan DownloadEvent)
		claims := &targetClaims{m: make(map[string]int)}

		// abort is closed when the consumer leaves the sequence early. Sends
		// unblock on it, not on the context: a caller cancellation must still
		// deliver each download's DetError(ErrCancelled) to a consumer that
		// is still reading, while a consumer break must never strand a
		// goroutine on an unread channel.
		abort := make(chan struct{})

		// send delivers one download's event to the orchestrator and reports
		// whether the consumer is still listening.
		send := func(ev DownloadEvent) bool {
			select {
			case events <- ev:
				return true
			case <-abort:
				return false
			}
		}

		runStates := make([]*runState, numValid)

		ops := defaultFSOps()

		if cfg.fs != nil {
			ops = *cfg.fs
		}

		for j, idx := range validIdx {

			rs := &runState{
				ctx:                runCtx,
				req:                &reqCopies[idx],
				index:              idx,
				sizeOnlyValidation: cfg.sizeOnlyValidation,
				claims:             claims,
				send:               send,
				fs:                 ops,
			}
			rs.size.Store(sizeUnsettled)

			runStates[j] = rs
		}

		// Each download's position in runStates is queued once on a
		// buffered channel; closing it lets the workers drain the queue
		// and exit.
		queue := make(chan int, numValid)

		for j := range validIdx {
			queue <- j
		}

		close(queue)

		// A pool of min(maxDownloads, numValid) workers pulls positions
		// off the queue and runs each download to completion; extra
		// workers would only exit immediately.
		workers := min(cfg.maxDownloads, numValid)

		for w := 0; w < workers; w++ {
			wg.Go(func() {
				for j := range queue {
					rs := runStates[j]

					if runCtx.Err() != nil {
						// Cancelled before starting: report like any
						// cancelled download so every download still emits
						// its terminal event.
						rs.emit(DetError, 0, ErrCancelled)
					} else {
						rs.downloadOne()
					}

					// A download that never reached the probe stays
					// unsettled; mark it unknown so the batch aggregate
					// can still resolve.
					rs.size.CompareAndSwap(sizeUnsettled, sizeUnknown)
				}
			})
		}

		// Close the event channel once every worker has exited; the
		// orchestrator relies on that close to terminate.
		go func() {
			wg.Wait()
			close(events)
		}()

		ticker := time.NewTicker(cfg.eventsEvery)
		defer ticker.Stop()

		terminalCount := 0

		for {
			select {
			case ev, ok := <-events:
				if !ok {
					return // channel closed: every download finished
				}

				terminal := terminalType(ev.Type)

				if !yield(ev) {
					close(abort) // consumer gone: unblock in-flight sends
					return       // defer cancel stops the batch
				}

				if terminal {
					terminalCount++

					if terminalCount == numValid {
						return // batch complete
					}
				}

			case <-ticker.C:
				downloaded := int64(0)

				for _, rs := range runStates {
					downloaded += rs.downloaded.Load()
				}

				if !yield(DownloadEvent{
					Index:           -1,
					Type:            DetDownloading,
					DownloadedBytes: downloaded,
					TotalBytes:      totalBytes(runStates),
				}) {
					close(abort) // consumer gone: unblock in-flight sends
					return
				}
			}
		}
	}
}

// defaultConcurrency returns the default number of simultaneous downloads:
// max(1, min(4, GOMAXPROCS/2)).
func defaultConcurrency() int {
	c := max(min(runtime.GOMAXPROCS(0)/2, 4), 1)
	return c
}
