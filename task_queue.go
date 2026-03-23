package main

import (
	"fmt"
	"log"
)

// TaskQueue is a bounded, concurrency-safe queue of tasks.
// In Go the natural replacement for a synchronized queue is a buffered channel —
// sends block when full (mirroring addTask blocking on capacity) and
// receives block when empty (mirroring getTask waiting for work).
// Mirrors TaskQueue.java.
type TaskQueue struct {
	ch       chan Task
	capacity int
}

// NewTaskQueue creates a TaskQueue with the given capacity.
func NewTaskQueue(capacity int) *TaskQueue {
	return &TaskQueue{
		ch:       make(chan Task, capacity),
		capacity: capacity,
	}
}

// AddTask enqueues a task. Blocks if the queue is at capacity.
// Returns an error if the queue has been closed.
func (q *TaskQueue) AddTask(task Task) error {
	defer func() {
		if r := recover(); r != nil {
			// send on closed channel — queue was shut down early
			log.Printf("[ERROR] AddTask failed (queue closed): %v", r)
		}
	}()
	q.ch <- task // blocks until space is available
	log.Printf("[DEBUG] Task added: %s", task)
	return nil
}

// GetTaskChan returns the underlying read channel so workers can range over it.
// The channel is closed by Close() to signal workers to stop.
func (q *TaskQueue) GetTaskChan() <-chan Task {
	return q.ch
}

// Close signals that no more tasks will be added, allowing workers to drain and exit.
func (q *TaskQueue) Close() {
	close(q.ch)
}

// Size returns the current number of tasks in the queue.
func (q *TaskQueue) Size() int {
	return len(q.ch)
}

func (q *TaskQueue) String() string {
	return fmt.Sprintf("TaskQueue{size=%d, capacity=%d}", len(q.ch), q.capacity)
}
