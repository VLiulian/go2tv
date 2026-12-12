package remotesource

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"go2tv.app/go2tv/v2/internal/mediasource"
)

func testMedia(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i * 7)
	}
	return b
}

// rangeUpstream serves media with byte ranges. fault, when set, may take over
// a request (by number, from 1) and report whether it did.
func rangeUpstream(t *testing.T, media []byte, fault func(n int64, w http.ResponseWriter, r *http.Request) bool) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := requests.Add(1)
		if fault != nil && fault(n, w, r) {
			return
		}
		w.Header().Set("Content-Type", "video/x-matroska")
		http.ServeContent(w, r, "movie.mkv", time.Time{}, bytes.NewReader(media))
	}))
	t.Cleanup(srv.Close)
	return srv, &requests
}

func openSource(t *testing.T, upstream string) *Source {
	t.Helper()
	src, err := New(context.Background(), upstream, "", nil)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	return src
}

func readAll(t *testing.T, src *Source) ([]byte, error) {
	t.Helper()
	r, err := src.Open(context.Background())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer r.Close()
	return io.ReadAll(r)
}

func shortenTimings(t *testing.T) {
	t.Helper()
	oldStall, oldBudget, oldFirst, oldMax := stallTimeout, retryBudget, firstRetry, maxRetry
	stallTimeout, retryBudget, firstRetry, maxRetry = 150*time.Millisecond, 3*time.Second, 10*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { stallTimeout, retryBudget, firstRetry, maxRetry = oldStall, oldBudget, oldFirst, oldMax })
}

func TestNewRequiresResumableUpstream(t *testing.T) {
	media := testMedia(4096)
	tt := []struct {
		name    string
		handler http.HandlerFunc
		wantErr error
	}{
		{
			name: "byte ranges",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.ServeContent(w, r, "movie.mp4", time.Time{}, bytes.NewReader(media))
			},
		},
		{
			name: "ranges ignored",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(media)
			},
			wantErr: ErrNotSeekable,
		},
		{
			name: "unknown size",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Range", "bytes 0-0/*")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(media[:1])
			},
			wantErr: ErrNotSeekable,
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()
			src, err := New(context.Background(), srv.URL+"/movie.mp4", "video/mp4", nil)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("New() error = %v, want %v", err, tc.wantErr)
			}
			if err != nil {
				return
			}
			defer src.Close()
			if src.Size() != int64(len(media)) {
				t.Fatalf("Size() = %d, want %d", src.Size(), len(media))
			}
		})
	}
}

// FFmpeg seeks by asking the loopback URL for byte ranges.
func TestLoopbackServesRanges(t *testing.T) {
	media := testMedia(100_000)
	srv, _ := rangeUpstream(t, media, nil)
	src := openSource(t, srv.URL+"/films/movie.mkv")

	if got, ok := mediasource.Lookup(src.Path()); !ok || got != mediasource.Source(src) {
		t.Fatal("Path() is not registered with mediasource")
	}

	tt := []struct {
		name       string
		rangeHdr   string
		wantStatus int
		want       []byte
	}{
		{name: "whole file", wantStatus: http.StatusOK, want: media},
		{name: "middle", rangeHdr: "bytes=40000-40999", wantStatus: http.StatusPartialContent, want: media[40000:41000]},
		{name: "tail", rangeHdr: "bytes=99000-", wantStatus: http.StatusPartialContent, want: media[99000:]},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, src.URL(), nil)
			if tc.rangeHdr != "" {
				req.Header.Set("Range", tc.rangeHdr)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("GET error = %v", err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != tc.wantStatus || !bytes.Equal(body, tc.want) {
				t.Fatalf("status %d, %d bytes; want %d, %d bytes", resp.StatusCode, len(body), tc.wantStatus, len(tc.want))
			}
			if ct := resp.Header.Get("Content-Type"); ct != "video/x-matroska" {
				t.Fatalf("Content-Type = %q", ct)
			}
		})
	}
}

func TestReaderResumesInterruptedUpstream(t *testing.T) {
	shortenTimings(t)
	media := testMedia(300_000)

	tt := []struct {
		name  string
		fault func(n int64, w http.ResponseWriter, r *http.Request) bool
	}{
		{
			// The connection dies mid-body, as when Wi-Fi drops.
			name: "dropped connection",
			fault: func(n int64, w http.ResponseWriter, r *http.Request) bool {
				if n < 2 || n > 4 {
					return false
				}
				start := rangeStart(r)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(media)-1, len(media)))
				w.Header().Set("Content-Length", strconv.Itoa(len(media)-start))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(media[start : start+20_000])
				panic(http.ErrAbortHandler)
			},
		},
		{
			// The socket stays open but data stops, as after a network switch.
			name: "stalled connection",
			fault: func(n int64, w http.ResponseWriter, r *http.Request) bool {
				if n != 2 {
					return false
				}
				start := rangeStart(r)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(media)-1, len(media)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(media[start : start+20_000])
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return true
			},
		},
		{
			name: "server errors",
			fault: func(n int64, w http.ResponseWriter, r *http.Request) bool {
				if n < 2 || n > 3 {
					return false
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			},
		},
		{
			// Some hosts answer open-ended ranges in fixed-size chunks.
			name: "capped responses",
			fault: func(n int64, w http.ResponseWriter, r *http.Request) bool {
				if n < 2 {
					return false
				}
				start := rangeStart(r)
				end := min(start+64_000, len(media))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end-1, len(media)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(media[start:end])
				return true
			},
		},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := rangeUpstream(t, media, tc.fault)
			src := openSource(t, srv.URL+"/movie.mkv")
			got, err := readAll(t, src)
			if err != nil {
				t.Fatalf("read error = %v", err)
			}
			if !bytes.Equal(got, media) {
				t.Fatalf("read %d bytes, content mismatch", len(got))
			}
		})
	}
}

func TestReaderStopsWhenUpstreamChanges(t *testing.T) {
	shortenTimings(t)
	media := testMedia(200_000)
	replaced := testMedia(150_000)
	srv, _ := rangeUpstream(t, media, func(n int64, w http.ResponseWriter, r *http.Request) bool {
		switch {
		case n == 2:
			start := rangeStart(r)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(media)-1, len(media)))
			w.Header().Set("Content-Length", strconv.Itoa(len(media)-start))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(media[:10_000])
			panic(http.ErrAbortHandler)
		case n > 2:
			http.ServeContent(w, r, "movie.mkv", time.Time{}, bytes.NewReader(replaced))
			return true
		}
		return false
	})
	src := openSource(t, srv.URL+"/movie.mkv")
	if _, err := readAll(t, src); !errors.Is(err, ErrChanged) {
		t.Fatalf("read error = %v, want %v", err, ErrChanged)
	}
}

func TestCloseInterruptsReaders(t *testing.T) {
	media := testMedia(200_000)
	srv, _ := rangeUpstream(t, media, func(n int64, w http.ResponseWriter, r *http.Request) bool {
		if n < 2 {
			return false
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(media)-1, len(media)))
		w.WriteHeader(http.StatusPartialContent)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		return true
	})
	src := openSource(t, srv.URL+"/movie.mkv")
	r, err := src.Open(context.Background())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := r.Read(make([]byte, 1024))
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	_ = src.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Read() succeeded after Close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read() still blocked after Close")
	}
	if _, ok := mediasource.Lookup(src.Path()); ok {
		t.Fatal("closed source still registered")
	}
}

func rangeStart(r *http.Request) int {
	var start int
	_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &start)
	return start
}
