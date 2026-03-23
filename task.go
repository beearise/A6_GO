package main

import "fmt"

// Task represents a unit of work to be processed by a worker goroutine.
// Mirrors Task.java.
type Task struct {
	TaskID           int
	Data             string
	ProcessingTimeMs int // simulated computational delay in milliseconds
}

func (t Task) String() string {
	return fmt.Sprintf("Task{id=%d, data='%s', delay=%dms}", t.TaskID, t.Data, t.ProcessingTimeMs)
}
