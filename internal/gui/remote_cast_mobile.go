//go:build android || ios

package gui

import (
	"context"
	"sync"
	"time"

	"go2tv.app/go2tv/v2/castprotocol"
	"go2tv.app/go2tv/v2/internal/remotesource"
	"go2tv.app/go2tv/v2/utils"
)

const (
	// chromecastReconnectWindow is how long the status watcher retries a
	// dead control connection before giving the session up. The receiver
	// keeps playing meanwhile, so a short network blip must not stop the TV.
	chromecastReconnectWindow = 45 * time.Second
	// chromecastControlReconnectWindow is the shorter wait behind a button
	// press that found the connection dead.
	chromecastControlReconnectWindow = 12 * time.Second
	chromecastReconnectTimeout       = 10 * time.Second
	chromecastReconnectPause         = 2 * time.Second
)

// remoteCastState belongs to the Chromecast session of a transcoded URL. It
// owns the loopback source and remembers where a broken cast stopped.
type remoteCastState struct {
	// reconnect lets one caller at a time replace a dead control connection.
	reconnect sync.Mutex

	mu  sync.Mutex
	src *remotesource.Source
	// Last source position the receiver reported, in seconds.
	position float64
	// Automatic reloads spent on this cast, and where the last one started.
	recoveries  int
	recoveredAt float64
	// Media and position of a cast that broke off, for the next Play.
	interruptedMedia    string
	interruptedPosition int
}

func (r *remoteCastState) setSource(src *remotesource.Source) {
	r.mu.Lock()
	old := r.src
	r.src = src
	r.mu.Unlock()
	if old != nil && old != src {
		_ = old.Close()
	}
}

func (r *remoteCastState) sourcePath() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.src == nil {
		return ""
	}
	return r.src.Path()
}

// beginCast resets per-cast state when new media starts.
func (r *remoteCastState) beginCast() {
	r.mu.Lock()
	r.position, r.recoveries = 0, 0
	r.mu.Unlock()
}

// chromecastRecoveryRefill is the healthy playback after a reload that
// gives a cast its full reload budget back.
const chromecastRecoveryRefill = 300.0

func (r *remoteCastState) notePosition(seconds float64) {
	r.mu.Lock()
	r.position = seconds
	if r.recoveries > 0 && seconds-r.recoveredAt >= chromecastRecoveryRefill {
		r.recoveries = 0
	}
	r.mu.Unlock()
}

func (r *remoteCastState) lastPosition() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.position
}

func (r *remoteCastState) recoveriesSpent() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.recoveries
}

// spendRecovery records an automatic reload starting at seconds.
func (r *remoteCastState) spendRecovery(seconds int) {
	r.mu.Lock()
	r.recoveries++
	r.recoveredAt = float64(seconds)
	r.mu.Unlock()
}

func (r *remoteCastState) noteInterrupted(media string) {
	r.mu.Lock()
	r.interruptedMedia, r.interruptedPosition = media, int(r.position)
	r.mu.Unlock()
}

// takeInterrupted returns, once, where the previous cast of media broke off.
func (r *remoteCastState) takeInterrupted(media string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	position := 0
	if media != "" && r.interruptedMedia == media {
		position = r.interruptedPosition
	}
	r.interruptedMedia, r.interruptedPosition = "", 0
	return position
}

// openRemoteTranscodeSource serves a video URL through a seekable loopback
// source, so the transcode knows its duration, can seek, and survives a
// dropped download. ok is false when the host cannot resume a download (no
// byte ranges); the caller then keeps the single live stream. A zero
// duration means the source is resilient but still has no timeline.
func openRemoteTranscodeSource(ctx context.Context, screen *FyneScreen, mediaURL, mediaType string) (path string, duration float64, ok bool) {
	src, err := remotesource.New(ctx, mediaURL, mediaType, screen.Debug)
	if err != nil {
		screen.remoteCast.setSource(nil)
		return "", 0, false
	}
	screen.remoteCast.setSource(src)
	duration, err = utils.DurationForMediaSecondsContext(ctx, screen.ffmpegPath, src.Path())
	if err != nil || duration <= 0 {
		duration = 0
	}
	return src.Path(), duration, true
}

// endRemoteCast releases the loopback source once its session is over.
func (screen *FyneScreen) endRemoteCast() {
	screen.remoteCast.setSource(nil)
}

// noteInterruptedCast remembers where a URL cast broke off, so pressing Play
// on the same URL continues there instead of from the start.
func (screen *FyneScreen) noteInterruptedCast() {
	if screen.ExternalMediaURL == nil || !screen.ExternalMediaURL.Checked || screen.mediaDuration <= 0 {
		return
	}
	screen.remoteCast.noteInterrupted(screen.MediaText.Text)
}

func (p *FyneScreen) currentChromecastActionID() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.chromecastActionID
}

// reconnectChromecast replaces a control connection that stopped answering
// without touching the media server, so a receiver that kept playing is
// picked up where it is. It returns nil when the device stays unreachable
// for window.
func reconnectChromecast(ctx context.Context, screen *FyneScreen, actionID uint64, dead *castprotocol.CastClient, window time.Duration) *castprotocol.CastClient {
	device := screen.getActiveDevice()
	if device.addr == "" {
		return nil
	}
	deadline := time.Now().Add(window)
	for !screen.remoteCast.reconnect.TryLock() {
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer screen.remoteCast.reconnect.Unlock()
	// The watcher and a button press can both find the same dead connection;
	// the second one reuses the first one's replacement.
	replaced := func() *castprotocol.CastClient {
		if current := screen.chromecastClient; current != nil && current != dead && current.IsConnected() && chromecastClientOwnsDevice(current, device) {
			return current
		}
		return nil
	}
	if current := replaced(); current != nil {
		return current
	}
	for time.Now().Before(deadline) {
		if ctx.Err() != nil || !screen.isChromecastActionCurrent(actionID) {
			return nil
		}
		if client, err := castprotocol.NewCastClient(device.addr); err == nil {
			client.LogOutput = screen.Debug
			connectCtx, cancel := context.WithTimeout(ctx, chromecastReconnectTimeout)
			err = client.ConnectContext(connectCtx)
			cancel()
			if err == nil {
				_, err = client.GetStatus()
			}
			if err == nil {
				if !screen.installChromecastClientForAction(actionID, client) {
					_ = client.Close(false)
					return nil
				}
				client.Log().Info("control connection restored", "Method", "reconnectChromecast")
				go dead.ForceClose()
				return client
			}
			_ = client.ForceClose()
		}
		timer := time.NewTimer(chromecastReconnectPause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
