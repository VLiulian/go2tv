package gui

import "testing"

func TestChromecastRecoveryStart(t *testing.T) {
	tt := []struct {
		name       string
		reason     string
		duration   float64
		position   float64
		recoveries int
		want       int
		recover    bool
	}{
		{name: "stream error mid-movie", reason: "ERROR", duration: 5400, position: 1800, want: 1797, recover: true},
		{name: "transcode ended early", reason: "FINISHED", duration: 5400, position: 1800, want: 1797, recover: true},
		{name: "natural end", reason: "FINISHED", duration: 5400, position: 5390},
		{name: "error in the last seconds", reason: "ERROR", duration: 5400, position: 5395},
		{name: "stopped from the TV", reason: "CANCELLED", duration: 5400, position: 1800},
		{name: "another sender took over", reason: "INTERRUPTED", duration: 5400, position: 1800},
		{name: "receiver lost the media", reason: "", duration: 5400, position: 1800},
		{name: "live stream without timeline", reason: "ERROR", position: 1800},
		{name: "never played", reason: "ERROR", duration: 5400},
		{name: "keeps failing", reason: "ERROR", duration: 5400, position: 1800, recoveries: chromecastMaxRecoveries},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := chromecastRecoveryStart(tc.reason, tc.duration, tc.position, tc.recoveries)
			if ok != tc.recover || got != tc.want {
				t.Fatalf("chromecastRecoveryStart() = %d, %v; want %d, %v", got, ok, tc.want, tc.recover)
			}
		})
	}
}

func TestInterruptedResumeStart(t *testing.T) {
	tt := []struct {
		name     string
		position int
		duration float64
		want     int
		resume   bool
	}{
		{name: "mid-movie", position: 1800, duration: 5400, want: 1800, resume: true},
		{name: "just started", position: 5, duration: 5400},
		{name: "credits", position: 5380, duration: 5400},
		{name: "no timeline", position: 1800},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := interruptedResumeStart(tc.position, tc.duration)
			if ok != tc.resume || got != tc.want {
				t.Fatalf("interruptedResumeStart() = %d, %v; want %d, %v", got, ok, tc.want, tc.resume)
			}
		})
	}
}
