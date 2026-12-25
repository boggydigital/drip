package drip

import (
	"testing"
)

func TestTerminalType(t *testing.T) {

	terminal := []DownloadEventType{
		DetCompleted,
		DetValidFileExists,
		DetExistsUnverified,
		DetError,
	}

	nonTerminal := []DownloadEventType{
		DetUnknown,
		DetResolving,
		DetResolved,
		DetStarting,
		DetResuming,
		DetRestarting,
		DetDownloading,
	}

	for _, typ := range terminal {
		if !terminalType(typ) {
			t.Errorf("terminalType(%v) = false, want true", typ)
		}
	}

	for _, typ := range nonTerminal {
		if terminalType(typ) {
			t.Errorf("terminalType(%v) = true, want false", typ)
		}
	}
}
