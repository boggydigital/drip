package drip

import "errors"

// Sentinel errors for the conditions callers branch on with errors.Is.
// Filesystem and transport errors are not sentinelized: they are wrapped
// with %w at their call sites, so the underlying causes — *os.PathError,
// fs.ErrPermission, os.ErrNotExist and net.Error timeouts — stay matchable
// alongside these. Every message carries the "drip: " prefix.
var (
	// ErrCancelled is reported when the run's context is done. The
	// caller's own context carries the cancellation cause.
	ErrCancelled = errors.New("drip: cancelled")

	// ErrNameUnresolved is reported when the file name cannot be resolved
	// from the response headers or the URL path.
	ErrNameUnresolved = errors.New("drip: cannot resolve file name from response headers or URL")

	// ErrInvalidRequest is reported when a DownloadRequest fails its shape
	// checks before the download starts.
	ErrInvalidRequest = errors.New("drip: invalid request")

	// ErrHttpStatus is reported on an unexpected HTTP status response.
	ErrHttpStatus = errors.New("drip: unexpected HTTP status")

	// ErrBadRange is reported when a range response is unusable: a 206 whose
	// Content-Range start does not match the requested offset, or a 416
	// whose Content-Range carries no usable total.
	ErrBadRange = errors.New("drip: bad range response")

	// ErrSizeMismatch is reported when the downloaded size differs from the
	// remote size.
	ErrSizeMismatch = errors.New("drip: size mismatch")

	// ErrInsecureDowngrade is reported when a redirect would downgrade from
	// https to http.
	ErrInsecureDowngrade = errors.New("drip: refusing HTTPS-to-HTTP downgrade")

	// ErrTargetConflict is reported when two requests in one batch resolve
	// to the same target file.
	ErrTargetConflict = errors.New("drip: target file conflict")
)
