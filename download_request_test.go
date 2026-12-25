package drip

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateRequestShape(t *testing.T) {

	cases := []struct {
		name string
		req  DownloadRequest
		want string // substring the error message must contain; "" = valid
	}{
		{"valid", DownloadRequest{Url: "http://example.com/f"}, ""},
		{"https valid", DownloadRequest{Url: "https://example.com/f?x=1"}, ""},
		{"target filename local", DownloadRequest{Url: "http://x/f", TargetFilename: "out.bin"}, ""},
		{"empty url", DownloadRequest{}, "invalid URL scheme"},
		{"bad scheme", DownloadRequest{Url: "ftp://example.com/f"}, "invalid URL scheme"},
		{"empty host", DownloadRequest{Url: "http://"}, "empty host"},
		{"bad parse", DownloadRequest{Url: "http://[::1"}, "cannot parse URL"},
		{"target name dotdot", DownloadRequest{Url: "http://x/f", TargetFilename: ".."}, "invalid target name"},
		{"target name escape", DownloadRequest{Url: "http://x/f", TargetFilename: "../evil"}, "invalid target name"},
		{"negative block size", DownloadRequest{Url: "http://x/f", BlockSize: -1}, "BlockSize must be >= 0"},
		{"negative estimated size", DownloadRequest{Url: "http://x/f", EstimatedSize: -5}, "EstimatedSize must be >= 0"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {

			err := validateRequestShape(&tc.req)

			if tc.want == "" {
				if err != nil {
					t.Fatalf("validateRequestShape = %v, want nil", err)
				}

				return
			}

			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestValidateRequestShapeSentinels(t *testing.T) {

	if err := validateRequestShape(&DownloadRequest{Url: "http://x/f", BlockSize: -1}); !errors.Is(err, ErrBlockSizeNegative) {
		t.Errorf("error = %v, want ErrBlockSizeNegative", err)
	}

	if err := validateRequestShape(&DownloadRequest{Url: "http://x/f", EstimatedSize: -5}); !errors.Is(err, ErrEstimatedSizeNegative) {
		t.Errorf("error = %v, want ErrEstimatedSizeNegative", err)
	}
}
