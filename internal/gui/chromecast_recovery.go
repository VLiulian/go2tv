package gui

const (
	// chromecastMaxRecoveries bounds automatic reloads of one cast, so a
	// stream that keeps failing at the same spot ends instead of looping.
	chromecastMaxRecoveries = 3
	// chromecastRecoveryRewind replays a few seconds the receiver may have
	// lost from its buffer when the stream broke.
	chromecastRecoveryRewind = 3
	// chromecastPrematureEndMargin separates a transcode that ended early
	// from one that reached the end of a slightly overestimated duration.
	chromecastPrematureEndMargin = 60.0
	// chromecastErrorEndMargin skips reloading an error in the last seconds.
	chromecastErrorEndMargin = 10.0
	// interruptedResumeMinimum and interruptedResumeTail match the playback
	// history rules: too early or too close to the end restarts from zero.
	interruptedResumeMinimum = 10
	interruptedResumeTail    = 30.0
)

// chromecastRecoveryStart decides whether a receiver that went idle in the
// middle of a transcoded cast should be reloaded, and from where. Only
// failures recover: a stop from the TV (CANCELLED) or another sender taking
// over (INTERRUPTED) ends the session as before.
func chromecastRecoveryStart(idleReason string, mediaDuration, lastPosition float64, recoveries int) (int, bool) {
	if mediaDuration <= 0 || lastPosition <= 0 || recoveries >= chromecastMaxRecoveries {
		return 0, false
	}
	switch idleReason {
	case "ERROR":
		if lastPosition >= mediaDuration-chromecastErrorEndMargin {
			return 0, false
		}
	case "FINISHED":
		// The transcode ended early, e.g. its source stayed unreachable.
		if lastPosition >= mediaDuration-chromecastPrematureEndMargin {
			return 0, false
		}
	default:
		return 0, false
	}
	return max(int(lastPosition)-chromecastRecoveryRewind, 0), true
}

// interruptedResumeStart returns where a cast of the same media restarts after
// the previous one broke off at position.
func interruptedResumeStart(position int, mediaDuration float64) (int, bool) {
	if mediaDuration <= 0 || position < interruptedResumeMinimum || float64(position) >= mediaDuration-interruptedResumeTail {
		return 0, false
	}
	return position, true
}
