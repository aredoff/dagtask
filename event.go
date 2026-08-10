package dagtask

import "time"

type EventType int

const (
	TaskStarted EventType = iota + 1
	TaskSucceeded
	TaskFailed
	TaskSkipped
)

func (t EventType) String() string {
	switch t {
	case TaskStarted:
		return "started"
	case TaskSucceeded:
		return "succeeded"
	case TaskFailed:
		return "failed"
	case TaskSkipped:
		return "skipped"
	default:
		return "unknown"
	}
}

type Event struct {
	Type     EventType
	Key      string
	Err      error
	Duration time.Duration
}

type EventHandler func(Event)
