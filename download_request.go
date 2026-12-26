package drip

import (
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"time"
)

// DownloadRequest describes one download. The zero value is invalid: Url is
// required.
type DownloadRequest struct {
	// Url is the Url to download. Required; must use the http or https scheme.
	Url string
	// TargetDir is the directory for the final file. "" means the current
	// working directory. It is created, with parents, when missing.
	TargetDir string
	// TargetFilename is the final file name. "" resolves it from the response
	// (Content-Disposition, then the Url path).
	TargetFilename string
	// Etag is a validator from an earlier attempt. "" means not provided.
	Etag string
	// LastModified is a validator from an earlier attempt. The zero value
	// means not provided.
	LastModified time.Time
	// EstimatedSize is consumer-supplied TotalBytes estimate.
	EstimatedSize int64
	// Client is used for the probe and the transfer. nil means the
	// library default client.
	Client *http.Client
	// Header is sent with every request drip makes. Values reach only the
	// Url's initial host, never redirect targets on other hosts. Headers
	// drip manages itself (Range, If-Range, Accept-Encoding) are rejected.
	Header http.Header
	// Force skips every freshness and resume check: the download always
	// starts from offset 0 and overwrites the final file.
	Force bool
}

// validateRequestShape performs the pure shape checks that Download runs over
// every request before launching any download, so an invalid request is
// reported with its index and consumes no concurrency slot. It touches no
// filesystem or network state.
func validateRequestShape(req *DownloadRequest) error {

	u, err := url.Parse(req.Url)
	if err != nil {
		return fmt.Errorf("%w: cannot parse URL %q: %w", ErrInvalidRequest, req.Url, err)
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%w: invalid URL scheme %q", ErrInvalidRequest, u.Scheme)
	}

	if u.Host == "" {
		return fmt.Errorf("%w: invalid URL %q: empty host", ErrInvalidRequest, req.Url)
	}

	if fn := req.TargetFilename; fn != "" && (fn != filepath.Base(fn) || !filepath.IsLocal(fn) || fn == ".") {
		return fmt.Errorf("%w: invalid target name %q", ErrInvalidRequest, req.TargetFilename)
	}

	if req.EstimatedSize < 0 {
		return fmt.Errorf("%w: EstimatedSize must be >= 0", ErrInvalidRequest)
	}

	for k := range req.Header {
		if ck := http.CanonicalHeaderKey(k); ck == "Range" || ck == "If-Range" || ck == "Accept-Encoding" {
			return fmt.Errorf("%w: header %q is managed by drip", ErrInvalidRequest, ck)
		}
	}

	return nil
}
