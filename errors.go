package drip

import (
	"errors"
	"fmt"
	"strconv"
)

// Sentinel errors for conditions callers branch on with errors.Is. Every
// message carries the "drip: " prefix so it reads correctly on its own.
var (
	// ErrCancelled is reported when the run's context is done. The
	// caller's own context carries the cancellation cause.
	ErrCancelled = errors.New("drip: cancelled")

	// ErrNameUnresolved is reported when the file name cannot be resolved
	// from the response headers or the URL path.
	ErrNameUnresolved = errors.New("drip: cannot resolve file name from response headers or URL")

	// ErrBlockSizeNegative is reported when BlockSize is negative.
	ErrBlockSizeNegative = errors.New("drip: BlockSize must be >= 0")

	// ErrEstimatedSizeNegative is reported when EstimatedSize is negative.
	ErrEstimatedSizeNegative = errors.New("drip: EstimatedSize must be >= 0")
)

// ErrHttpStatus reports an unexpected HTTP status response.
func ErrHttpStatus(status string) error {
	return errors.New("drip: unexpected HTTP status: " + status)
}

// ErrInssecureDowngrade reports a refused https-to-http downgrade.
func ErrInssecureDowngrade(url string) error {
	return errors.New("drip: refusing HTTPS-to-HTTP downgrade to " + strconv.Quote(url))
}

// ErrUrlUnparsable reports a URL that cannot be parsed; cause is the
// parser's error.
func ErrUrlUnparsable(url string, cause error) error {
	return errors.New("drip: cannot parse URL " + strconv.Quote(url) + ": " + cause.Error())
}

// ErrUrlSchemeInvalid reports a URL whose scheme is not http or https.
func ErrUrlSchemeInvalid(scheme string) error {
	return errors.New("drip: invalid URL scheme " + strconv.Quote(scheme))
}

// ErrUrlHostEmpty reports a URL with an empty host.
func ErrUrlHostEmpty(url string) error {
	return errors.New("drip: invalid URL " + strconv.Quote(url) + ": empty host")
}

// ErrTargetNameInvalid reports a TargetFilename that is not a bare file
// name.
func ErrTargetNameInvalid(name string) error {
	return errors.New("drip: invalid target name " + strconv.Quote(name))
}

// ErrWorkingDirUnresolved reports that the working directory could not be
// resolved; cause is the OS error.
func ErrWorkingDirUnresolved(cause error) error {
	return errors.New("drip: cannot resolve working directory: " + cause.Error())
}

// ErrDirCreateFailed reports that the target directory could not be
// created; cause is the OS error.
func ErrDirCreateFailed(dir string, cause error) error {
	return errors.New("drip: cannot create target directory " + strconv.Quote(dir) + ": " + cause.Error())
}

// ErrDirNotWritable reports that the target directory does not accept new
// files; cause is the OS error from the write probe.
func ErrDirNotWritable(dir string, cause error) error {
	return errors.New("drip: target directory " + strconv.Quote(dir) + " is not writable: " + cause.Error())
}

// ErrStatFinalFailed reports a stat failure for the final file; cause is
// the OS error.
func ErrStatFinalFailed(cause error) error {
	return errors.New("drip: cannot stat final file: " + cause.Error())
}

// ErrStatPartialFailed reports a stat failure for the partial file; cause
// is the OS error.
func ErrStatPartialFailed(cause error) error {
	return errors.New("drip: cannot stat partial file: " + cause.Error())
}

// ErrCreatePartialFailed reports that the partial file could not be
// created; cause is the OS error.
func ErrCreatePartialFailed(cause error) error {
	return errors.New("drip: cannot create partial file: " + cause.Error())
}

// ErrOpenPartialFailed reports that the partial file could not be opened;
// cause is the OS error.
func ErrOpenPartialFailed(cause error) error {
	return errors.New("drip: cannot open partial file: " + cause.Error())
}

// ErrClosePartialFailed reports that the partial file could not be closed;
// cause is the OS error.
func ErrClosePartialFailed(cause error) error {
	return errors.New("drip: cannot close partial file: " + cause.Error())
}

// ErrTruncatePartialFailed reports that the partial file could not be
// truncated; cause is the OS error.
func ErrTruncatePartialFailed(cause error) error {
	return errors.New("drip: cannot truncate partial file: " + cause.Error())
}

// ErrSyncPartialFailed reports that the partial file could not be synced;
// cause is the OS error.
func ErrSyncPartialFailed(cause error) error {
	return errors.New("drip: cannot sync partial file: " + cause.Error())
}

// ErrRemoveStalePartialFailed reports that a stale partial file could not
// be removed; cause is the OS error.
func ErrRemoveStalePartialFailed(cause error) error {
	return errors.New("drip: cannot remove stale partial: " + cause.Error())
}

// ErrRemovePartialFailed reports that a partial file could not be removed
// after a primary failure; cause is the OS error.
func ErrRemovePartialFailed(cause error) error {
	return errors.New("drip: cannot remove partial: " + cause.Error())
}

// ErrRenamePartialFailed reports that the partial file could not be renamed
// to its final path; cause is the OS error.
func ErrRenamePartialFailed(cause error) error {
	return errors.New("drip: cannot rename partial to final file: " + cause.Error())
}

// ErrBuildRequestFailed reports that an HTTP request could not be built for
// the given operation ("probe" or "transfer"); cause is the build error.
func ErrBuildRequestFailed(op string, cause error) error {
	return errors.New("drip: cannot build " + op + " request: " + cause.Error())
}

// ErrProbeRequestFailed reports that the probe request failed; cause is the
// HTTP client error.
func ErrProbeRequestFailed(cause error) error {
	return errors.New("drip: probe request failed: " + cause.Error())
}

// ErrTransferRequestFailed reports that the transfer request failed; cause
// is the HTTP client error.
func ErrTransferRequestFailed(cause error) error {
	return errors.New("drip: transfer request failed: " + cause.Error())
}

// ErrTransferFailed reports that streaming the response body into the
// partial failed; cause is the read or write error.
func ErrTransferFailed(cause error) error {
	return errors.New("drip: transfer failed: " + cause.Error())
}

// ErrBadRangeResponse reports a 206 response whose Content-Range start does
// not match the requested offset.
func ErrBadRangeResponse(start int64, ok bool, want int64) error {
	return fmt.Errorf("drip: unexpected 206 Content-Range (start=%d, ok=%v, want %d)", start, ok, want)
}

// ErrContentRangeMalformed reports a 416 response whose Content-Range
// header carries no usable total.
func ErrContentRangeMalformed(header string) error {
	return errors.New("drip: 416 response with malformed Content-Range " + strconv.Quote(header))
}

// ErrSizeMismatch reports that the downloaded size does not match the
// remote size.
func ErrSizeMismatch(got, want int64) error {
	return fmt.Errorf("drip: size mismatch: got %d bytes, want %d", got, want)
}
