package drip

import (
	"net/http"
	"time"
)

// DownloadResponse captures what the run learned about the remote resource.
// It is the semantic counterpart of [DownloadRequest]: the request carries
// what the caller knows, the response carries what drip learned. A new
// pointer is allocated whenever its contents change (DetResolved and
// DetRestarting); a response kept from an earlier event never changes
// underneath the caller.
type DownloadResponse struct {
	// Url is the post-redirect URL that served the content.
	Url string
	// Size is the remote size in bytes; -1 when unknown.
	Size int64
	// Etag is the server's Etag; "" when the server sent none.
	Etag string
	// LastModified is the server's Last-Modified; zero when the server sent
	// none.
	LastModified time.Time

	// rangeSupported is internal: a 206 response proved range requests work
	// (Accept-Ranges is not trusted). Used only for the resume decision.
	rangeSupported bool
}

// collectValidators records the server's validators.
func collectValidators(resp *http.Response, out *DownloadResponse) {
	out.Etag = resp.Header.Get("ETag")

	// A malformed Last-Modified is treated as not sent (fixed semantics).
	if lm, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		out.LastModified = lm
	}
}

// refreshFacts returns a new response built from prev, updated with what a
// 200 restart response provides. Fields update only when the response
// provides them.
func refreshFacts(prev *DownloadResponse, resp *http.Response) *DownloadResponse {

	out := &DownloadResponse{
		Url:            prev.Url,
		Size:           prev.Size,
		Etag:           prev.Etag,
		LastModified:   prev.LastModified,
		rangeSupported: prev.rangeSupported,
	}

	if resp.ContentLength >= 0 {
		out.Size = resp.ContentLength
	}

	if etag := resp.Header.Get("ETag"); etag != "" {
		out.Etag = etag
	}

	if lm, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		out.LastModified = lm
	}

	return out
}
