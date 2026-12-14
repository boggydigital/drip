package main

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	DefaultUserAgent   = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.2 Safari/605.1.15"
	partialDownloadExt = ".download"
	timeoutSeconds     = 10
	blockSize          = 32 * 1024
)

type DownloadHashes struct {
	Md5    string
	Sha256 string
}

type DownloadRequest struct {
	Url            *url.URL
	HttpClient     *http.Client
	Header         http.Header
	Ctx            *context.Context
	DstDirectory   string
	DstFilename    string
	EstimatedBytes int64
	Hashes         *DownloadHashes
	Force          bool
}

func Get(req *DownloadRequest) error {

	if req == nil || req.Url == nil {
		return errors.New("valid url required")
	}

	if req.HttpClient == nil {
		req.HttpClient = http.DefaultClient
	}

	zbrResp, err := getZeroBytesRangeResponse(req)
	if err != nil {
		return err
	}

	if err = zbrResp.Body.Close(); err != nil {
		return err
	}

	if zbrResp.StatusCode == http.StatusNotModified {
		// TODO: handle not modified, check existing
		return nil
	}

	dstPath, err := resolveDstPath(req, zbrResp)
	if err != nil {
		return err
	}

	if err = dstPathExists(dstPath, zbrResp); err == nil {
		// return early, destination file exists and matches size and modification date (when provided)
		return nil
	} else if os.IsNotExist(err) {
		// do nothing
	} else {
		return err
	}

	partialDstFile, err := getPartialDownloadFile(dstPath, zbrResp)
	if err != nil {
		return err
	}

	fmt.Println(partialDstFile, dstPath)

	return nil
}

func getZeroBytesRangeResponse(req *DownloadRequest) (*http.Response, error) {
	zbrReq, err := http.NewRequest(http.MethodGet, req.Url.String(), http.NoBody)
	if err != nil {
		return nil, err
	}

	zbrReq.Header.Set("Range", "bytes=0-0")

	// TODO: fill headers from req

	zbrResp, err := req.HttpClient.Do(zbrReq)
	if err != nil {
		return nil, err
	}

	if err := zbrResp.Body.Close(); err != nil {
		return nil, err
	}

	switch zbrResp.StatusCode {
	case http.StatusOK:
		// do nothing
	case http.StatusPartialContent:
		//do nothing
	case http.StatusNotModified:
		// do nothing
	default:
		return nil, errors.New(zbrResp.Status)
	}

	return zbrResp, nil
}

func resolveDstPath(req *DownloadRequest, resp *http.Response) (string, error) {

	switch req.DstDirectory {
	case "":
	// do nothing
	default:
		if _, err := os.Stat(req.DstDirectory); os.IsNotExist(err) {
			if err = os.MkdirAll(req.DstDirectory, 0775); err != nil {
				return "", err
			}
		}
	}

	switch req.DstFilename {
	case "":

		cdf, err := contentDispositionFilename(resp)
		if err != nil {
			return "", err
		}
		if cdf != "" {
			return filepath.Join(req.DstDirectory, cdf), nil
		}

		if rupf := responseUrlPathFilename(resp); rupf != "" {
			return filepath.Join(req.DstDirectory, rupf), nil
		}
	default:
		return filepath.Join(req.DstDirectory, req.DstFilename), nil
	}

	return "", errors.New("cannot resolve dst path")
}

func contentDispositionFilename(resp *http.Response) (string, error) {

	contentDisposition := resp.Header.Get("Content-Disposition")
	if strings.TrimSpace(contentDisposition) == "" {
		return "", nil
	}

	// https://www.rfc-editor.org/info/rfc1521/
	_, params, err := mime.ParseMediaType(contentDisposition)
	if err != nil {
		return "", err
	}

	// https://www.rfc-editor.org/info/rfc5987/
	if fnp, ok := params["filename"]; ok {
		if !utf8.ValidString(fnp) {
			return "", errors.New("invalid utf-8 filename")
		}
		return filepath.Base(fnp), nil
	}

	return "", nil
}

func contentRangeLength(resp *http.Response) (int64, error) {

	var lengthStr string

	if contentRange := strings.TrimSpace(resp.Header.Get("Content-Range")); contentRange != "" {
		if !strings.HasPrefix(strings.ToLower(contentRange), "bytes ") {
			return 0, errors.New("expected bytes content-range")
		}

		if _, crs, ok := strings.Cut(contentRange, "/"); ok && crs != "*" {
			lengthStr = crs
		}
	}

	if lengthStr == "" {
		if cls := strings.TrimSpace(resp.Header.Get("Content-Length")); cls != "" {
			lengthStr = cls
		}
	}

	switch lengthStr {
	case "":
		return 0, nil
	default:
		return strconv.ParseInt(lengthStr, 10, 64)
	}
}

func dstPathExists(dstPath string, resp *http.Response) error {

	if stat, err := os.Stat(dstPath); err == nil {

		var contentLength int64
		contentLength, err = contentRangeLength(resp)
		if err != nil {
			return err
		}

		if stat.Size() == contentLength {

			lastModified := resp.Header.Get("Last-Modified")
			switch lastModified {
			case "":
				return nil
			default:
				modTimeStr := stat.ModTime().UTC().Format(http.TimeFormat)
				if modTimeStr == lastModified {
					return nil
				}
			}
		}

	} else {
		return err
	}

	return os.ErrNotExist
}

func responseUrlPathFilename(resp *http.Response) string {

	rup := resp.Request.URL.Path

	switch rup {
	case "":
		return rup
	default:
		if strings.HasSuffix(rup, "/") {
			return ""
		}
		return filepath.Base(rup)
	}
}

func getPartialDownloadFile(dstPath string, resp *http.Response) (*os.File, error) {

	partialDstPath := dstPath + partialDownloadExt
	var createPartial bool

	if stat, err := os.Stat(partialDstPath); err == nil {

		if resp.Header.Get("Accept-Ranges") != "bytes" {
			createPartial = true
		} else if lms := resp.Header.Get("Last-Modified"); lms != "" {
			if lastModified, err := time.Parse(http.TimeFormat, lms); err == nil {
				if lastModified.After(stat.ModTime().UTC()) {
					createPartial = true
				}
			} else {
				return nil, err
			}
		} else {
			crl, err := contentRangeLength(resp)
			if err != nil {
				return nil, err
			}

			if crl <= stat.Size() {
				createPartial = true
			}
		}

	} else if os.IsNotExist(err) {
		createPartial = true
	} else {
		return nil, err
	}

	switch createPartial {
	case true:
		return os.Create(partialDstPath)
	default:
		return os.Open(partialDstPath)
	}

}

func downloadRequest(partialDownloadFile *os.File, resp *http.Response) (*http.Request, error) {
	return nil, nil
}

func main() {

	http.HandleFunc("GET /file", getFile)
	http.HandleFunc("GET /test.txt", getTestFile)

	go func() {
		if err := http.ListenAndServe(":12345", nil); err != nil {
			panic(err)
		}
	}()

	reqUrl, err := url.Parse("http://localhost:12345/file")
	if err != nil {
		panic(err)
	}

	dlReq := new(DownloadRequest{
		Url:          reqUrl,
		DstDirectory: "/Users/boggydigital/Downloads",
	})

	if err := Get(dlReq); err != nil {
		panic(err)
	}

}

func getFile(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/test.txt", http.StatusTemporaryRedirect)
}

func getTestFile(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "test.txt")
}
