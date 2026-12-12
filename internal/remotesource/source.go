// Package remotesource serves a remote http(s) media URL on loopback as a
// seekable mediasource.Source.
//
// FFmpeg then reads the media through HTTP range requests, so a transcoded URL
// cast can probe its duration and seek like a local file. It also keeps the
// download alive: a dropped or stalled upstream connection is reopened at the
// same byte offset instead of ending the stream. Android's FFmpeg is built
// without TLS, so this also gives it https sources.
package remotesource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go2tv.app/go2tv/v2/internal/logging"
	"go2tv.app/go2tv/v2/internal/mediasource"
)

var (
	// ErrNotSeekable means the upstream ignores byte ranges or hides its
	// size; callers keep their single-stream fallback for it.
	ErrNotSeekable = errors.New("remotesource: upstream does not support byte ranges")
	// ErrChanged means the upstream now serves different bytes than when
	// the source was opened, so resuming would corrupt the stream.
	ErrChanged = errors.New("remotesource: upstream content changed")
	// ErrClosed is returned by readers of a closed source.
	ErrClosed = errors.New("remotesource: closed")
)

// Timings are variables so tests can shorten them.
var (
	probeTimeout = 20 * time.Second
	// stallTimeout is how long a read may wait without data before the
	// upstream connection counts as dead. A socket left on a network that
	// Android switched away from never errors on its own.
	stallTimeout = 20 * time.Second
	// retryBudget bounds how long a reader keeps reopening a failing
	// upstream without receiving a byte.
	retryBudget = 90 * time.Second
	firstRetry  = 500 * time.Millisecond
	maxRetry    = 8 * time.Second
)

var upstreamClient = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 15 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout:       90 * time.Second,
	},
}

var sourceSeq atomic.Uint64

// Source is one remote URL served on loopback for one playback session.
type Source struct {
	upstream   string
	size       int64
	mime       string
	name       string
	path       string
	url        string
	client     *http.Client
	log        *slog.Logger
	ctx        context.Context
	cancel     context.CancelFunc
	server     *http.Server
	unregister func()
	closeOnce  sync.Once
}

// New checks that rawURL serves byte ranges with a known size, then serves it
// on loopback. mimeHint is used when the upstream sends no useful type.
// logOutput may be nil. Close releases the listener and cancels readers.
func New(ctx context.Context, rawURL, mimeHint string, logOutput io.Writer) (*Source, error) {
	return newSource(ctx, upstreamClient, rawURL, mimeHint, logOutput)
}

func newSource(ctx context.Context, client *http.Client, rawURL, mimeHint string, logOutput io.Writer) (*Source, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("remotesource: parse url: %w", err)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
	default:
		return nil, ErrNotSeekable
	}

	size, upstreamType, err := probe(ctx, client, rawURL)
	if err != nil {
		return nil, err
	}

	log := logging.Discard
	if logOutput != nil {
		log = logging.NewJSON(logOutput)
	}

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("remotesource: listen: %w", err)
	}

	name := mediaName(parsed)
	id := strconv.FormatUint(sourceSeq.Add(1), 10)
	sourceCtx, cancel := context.WithCancel(context.Background())
	s := &Source{
		upstream: rawURL,
		size:     size,
		mime:     chooseMIME(upstreamType, mimeHint),
		name:     name,
		// Logical path only: mediasource resolves it before any disk access.
		path:   filepath.Join(os.TempDir(), "go2tv-remote", id, name),
		url:    "http://" + listener.Addr().String() + "/" + id + "/" + url.PathEscape(name),
		client: client,
		log:    log,
		ctx:    sourceCtx,
		cancel: cancel,
	}
	s.server = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return sourceCtx },
	}
	s.unregister = mediasource.Register(s.path, s)
	go func() { _ = s.server.Serve(listener) }()

	log.Debug("remote source ready", "Method", "remotesource.New", "Size", size, "MIME", s.mime)
	return s, nil
}

// probe asks for the first byte: only a 206 with a full Content-Range proves
// the upstream can resume at any offset. HEAD is not used because many media
// hosts answer it differently from GET.
func probe(ctx context.Context, client *http.Client, rawURL string) (int64, string, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, "", fmt.Errorf("remotesource: probe request: %w", err)
	}
	req.Header.Set("Range", "bytes=0-0")
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", fmt.Errorf("remotesource: probe: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusPartialContent:
		start, _, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok || start != 0 || total <= 0 {
			return 0, "", ErrNotSeekable
		}
		return total, resp.Header.Get("Content-Type"), nil
	case http.StatusOK:
		return 0, "", ErrNotSeekable
	default:
		return 0, "", fmt.Errorf("remotesource: probe status %d", resp.StatusCode)
	}
}

// parseContentRange reads "bytes start-end/total"; total is -1 when "*".
func parseContentRange(v string) (start, end, total int64, ok bool) {
	rest, found := strings.CutPrefix(strings.TrimSpace(v), "bytes ")
	if !found {
		return 0, 0, 0, false
	}
	span, size, found := strings.Cut(rest, "/")
	if !found {
		return 0, 0, 0, false
	}
	first, last, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, 0, false
	}
	var err error
	if start, err = strconv.ParseInt(first, 10, 64); err != nil || start < 0 {
		return 0, 0, 0, false
	}
	if end, err = strconv.ParseInt(last, 10, 64); err != nil || end < start {
		return 0, 0, 0, false
	}
	total = -1
	if size != "*" {
		if total, err = strconv.ParseInt(size, 10, 64); err != nil || total <= end {
			return 0, 0, 0, false
		}
	}
	return start, end, total, true
}

func mediaName(u *url.URL) string {
	name := path.Base(u.Path)
	switch name {
	case "", ".", "/":
		return "media"
	}
	return name
}

func chooseMIME(upstream, hint string) string {
	mt, _, err := mime.ParseMediaType(upstream)
	if err != nil {
		mt = ""
	}
	switch strings.ToLower(mt) {
	case "", "application/octet-stream", "binary/octet-stream", "text/plain":
		if hint != "" {
			return hint
		}
		return "application/octet-stream"
	}
	return mt
}

// Path is the logical media path to hand to the playback pipeline.
func (s *Source) Path() string { return s.path }

// URL is the loopback URL FFmpeg reads with range requests.
func (s *Source) URL() string { return s.url }

func (s *Source) MIME() string { return s.mime }

func (s *Source) Size() int64 { return s.size }

// Close stops serving and interrupts every open reader.
func (s *Source) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.unregister()
		s.cancel()
		err = s.server.Close()
	})
	return err
}

func (s *Source) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	served, err := url.Parse(s.url)
	if err != nil || r.URL.Path != served.Path {
		http.NotFound(w, r)
		return
	}
	mediasource.Serve(w, r, s.name, s)
}

// Open returns an independent reader. No request is made until it reads.
func (s *Source) Open(ctx context.Context) (io.ReadSeekCloser, error) {
	if s.ctx.Err() != nil {
		return nil, ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	return &reader{src: s, ctx: ctx, cancel: cancel, stop: stop}, nil
}

type reader struct {
	src    *Source
	ctx    context.Context
	cancel context.CancelFunc
	stop   func() bool

	mu      sync.Mutex
	closed  bool
	pos     int64
	body    io.ReadCloser
	bodyEnd int64 // exclusive end offset of the open response
	// abort cancels the open response; its stall watchdog fires it.
	abort    context.CancelFunc
	watchdog *time.Timer
}

// URL lets reader-based pipelines hand FFmpeg the seekable loopback URL.
func (r *reader) URL() string { return r.src.url }

func (r *reader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}

	var failingSince time.Time
	delay := firstRetry
	for {
		if r.pos >= r.src.size {
			return 0, io.EOF
		}
		err := r.ensureBody()
		if err == nil {
			var n int
			n, err = r.readBody(p)
			if n > 0 {
				return n, nil
			}
			if err == nil {
				continue
			}
			if errors.Is(err, io.EOF) && r.pos == r.bodyEnd {
				// The upstream capped this response; continue from here.
				r.dropBody()
				continue
			}
		}
		if ctxErr := r.ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		if errors.Is(err, ErrChanged) || isPermanent(err) {
			return 0, err
		}

		now := time.Now()
		if failingSince.IsZero() {
			failingSince = now
		}
		if now.Sub(failingSince) >= retryBudget {
			return 0, fmt.Errorf("remotesource: upstream unavailable: %w", err)
		}
		r.src.log.Debug("upstream interrupted, resuming", "Method", "remotesource.Read", "Offset", r.pos, "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return 0, r.ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, maxRetry)
	}
}

// readBody reads with a watchdog so a silent socket counts as a failure.
func (r *reader) readBody(p []byte) (int, error) {
	r.watchdog.Reset(stallTimeout)
	n, err := r.body.Read(p)
	r.watchdog.Stop()
	r.pos += int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) && r.pos < r.bodyEnd {
			err = io.ErrUnexpectedEOF
		}
		if n == 0 {
			r.dropBody()
		}
	}
	return n, err
}

func (r *reader) ensureBody() error {
	if r.body != nil {
		return nil
	}
	reqCtx, abort := context.WithCancel(r.ctx)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, r.src.upstream, nil)
	if err != nil {
		abort()
		return permanentError{fmt.Errorf("remotesource: request: %w", err)}
	}
	req.Header.Set("Range", "bytes="+strconv.FormatInt(r.pos, 10)+"-")
	resp, err := r.src.client.Do(req)
	if err != nil {
		abort()
		return fmt.Errorf("remotesource: upstream: %w", err)
	}

	end := r.src.size
	switch resp.StatusCode {
	case http.StatusPartialContent:
		start, last, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok || start != r.pos || (total != -1 && total != r.src.size) {
			resp.Body.Close()
			abort()
			return ErrChanged
		}
		end = last + 1
	case http.StatusOK:
		// Only a whole-body answer to offset 0 is the same stream.
		if r.pos != 0 || (resp.ContentLength >= 0 && resp.ContentLength != r.src.size) {
			resp.Body.Close()
			abort()
			return ErrChanged
		}
	default:
		resp.Body.Close()
		abort()
		err := fmt.Errorf("remotesource: upstream status %d", resp.StatusCode)
		if retryableStatus(resp.StatusCode) {
			return err
		}
		return permanentError{err}
	}

	r.body, r.bodyEnd, r.abort = resp.Body, end, abort
	// Each response gets its own watchdog bound to its own cancel, so a late
	// firing can never touch the next response.
	r.watchdog = time.AfterFunc(stallTimeout, abort)
	r.watchdog.Stop()
	return nil
}

func (r *reader) dropBody() {
	if r.body == nil {
		return
	}
	r.watchdog.Stop()
	r.abort()
	_ = r.body.Close()
	r.body, r.abort, r.watchdog = nil, nil, nil
}

func (r *reader) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, ErrClosed
	}
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.pos + offset
	case io.SeekEnd:
		abs = r.src.size + offset
	default:
		return 0, errors.New("remotesource: invalid whence")
	}
	if abs < 0 {
		return 0, errors.New("remotesource: negative position")
	}
	if abs != r.pos {
		r.dropBody()
		r.pos = abs
	}
	return abs, nil
}

func (r *reader) Close() error {
	// Cancel first: it interrupts a blocked Read so the lock frees up.
	r.cancel()
	r.stop()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	r.dropBody()
	return nil
}

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

func isPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

func retryableStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return true
	}
	return code >= 500
}
