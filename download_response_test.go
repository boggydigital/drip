package drip

import (
	"net/http"
	"testing"
	"time"
)

func TestCollectValidators(t *testing.T) {

	lm := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

	t.Run("both validators", func(t *testing.T) {

		resp := &http.Response{Header: http.Header{
			"ETag":          []string{`"v1"`},
			"Last-Modified": []string{lm.Format(http.TimeFormat)},
		}}

		out := &DownloadResponse{}
		collectValidators(resp, out)

		if out.Etag != `"v1"` {
			t.Errorf("Etag = %q, want %q", out.Etag, `"v1"`)
		}

		if !out.LastModified.Equal(lm) {
			t.Errorf("LastModified = %v, want %v", out.LastModified, lm)
		}
	})

	t.Run("malformed last-modified ignored", func(t *testing.T) {

		resp := &http.Response{Header: http.Header{
			"ETag":          []string{`"v1"`},
			"Last-Modified": []string{"not-a-date"},
		}}

		out := &DownloadResponse{}
		collectValidators(resp, out)

		if out.Etag != `"v1"` {
			t.Errorf("Etag = %q, want %q", out.Etag, `"v1"`)
		}

		if !out.LastModified.IsZero() {
			t.Errorf("LastModified = %v, want zero", out.LastModified)
		}
	})

	t.Run("no headers", func(t *testing.T) {

		resp := &http.Response{Header: http.Header{}}

		out := &DownloadResponse{}
		collectValidators(resp, out)

		if out.Etag != "" || !out.LastModified.IsZero() {
			t.Errorf("collectValidators = (%q, %v), want zero values", out.Etag, out.LastModified)
		}
	})
}

func TestRefreshFacts(t *testing.T) {

	lm := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)

	prev := &DownloadResponse{
		Url:            "https://example.com/f",
		Size:           100,
		Etag:           `"v1"`,
		LastModified:   lm,
		rangeSupported: true,
	}

	t.Run("updates from response", func(t *testing.T) {

		newLM := lm.Add(48 * time.Hour)

		resp := &http.Response{
			ContentLength: 200,
			Header: http.Header{
				"ETag":          []string{`"v2"`},
				"Last-Modified": []string{newLM.Format(http.TimeFormat)},
			},
		}

		out := refreshFacts(prev, resp)

		if out.Url != prev.Url || !out.rangeSupported {
			t.Errorf("preserved fields changed: %+v", out)
		}

		if out.Size != 200 {
			t.Errorf("Size = %d, want 200", out.Size)
		}

		if out.Etag != `"v2"` {
			t.Errorf("Etag = %q, want %q", out.Etag, `"v2"`)
		}

		if !out.LastModified.Equal(newLM) {
			t.Errorf("LastModified = %v, want %v", out.LastModified, newLM)
		}
	})

	t.Run("missing headers preserve prev", func(t *testing.T) {

		resp := &http.Response{ContentLength: -1, Header: http.Header{}}

		out := refreshFacts(prev, resp)

		if out.Size != 100 || out.Etag != `"v1"` || !out.LastModified.Equal(lm) {
			t.Errorf("prev not preserved: %+v", out)
		}

		if out.Url != prev.Url || !out.rangeSupported {
			t.Errorf("preserved fields changed: %+v", out)
		}
	})
}
