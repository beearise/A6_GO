package main

import (
	"fmt"
	"time"
)

// TaskResult holds the outcome of processing a single task.
// Mirrors TaskResult.java.
type TaskResult struct {
	TaskID              int
	WorkerName          string
	Result              string
	ProcessingDurationMs int64
	CompletedAt         time.Time
}

func (r TaskResult) String() string {
	ts := r.CompletedAt.Format("15:04:05.000")
	return fmt.Sprintf("[%s] Worker=%-10s | Task #%3d | Duration=%4dms | Result=%s",
		ts, r.WorkerName, r.TaskID, r.ProcessingDurationMs, r.Result)
}
