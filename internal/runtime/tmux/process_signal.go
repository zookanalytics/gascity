package tmux

type processSignal string

const (
	processSignalTerm processSignal = "TERM"
	processSignalKill processSignal = "KILL"
	// processSignalChild has a tmux server reap its exited children.
	processSignalChild processSignal = "CHLD"
)
