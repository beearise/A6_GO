package main

import (
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

// runWorker is the goroutine function that mirrors WorkerThread.java.
// It drains the task queue, processes each task, and stores results.
// It signals completion via the WaitGroup when the queue channel is closed.
func runWorker(name string, queue *TaskQueue, store *ResultStore, wg *sync.WaitGroup) {
	defer wg.Done()

	log.Printf("[INFO]  %s started.", name)
	tasksProcessed := 0

	// Ranging over a channel blocks until a task arrives and exits cleanly
	// when the channel is closed — the Go equivalent of polling with a timeout
	// and checking for a null/sentinel return value.
	for task := range queue.GetTaskChan() {
		result, err := processTask(name, task)
		if err != nil {
			log.Printf("[ERROR] %s encountered an error processing Task #%d: %v", name, task.TaskID, err)
			continue
		}
		store.AddResult(result)
		tasksProcessed++
	}

	log.Printf("[INFO]  %s completed. Total tasks processed: %d", name, tasksProcessed)
}

// processTask simulates computational work by sleeping for the task's delay,
// then returns a TaskResult with the transformed data.
// Mirrors WorkerThread.processTask().
func processTask(workerName string, task Task) (TaskResult, error) {
	log.Printf("[INFO]  %s processing Task #%d...", workerName, task.TaskID)
	start := time.Now()

	// Simulate processing delay — mirrors Thread.sleep(task.getProcessingTimeMs())
	time.Sleep(time.Duration(task.ProcessingTimeMs) * time.Millisecond)

	processed, err := transformData(task.Data)
	if err != nil {
		return TaskResult{}, fmt.Errorf("transform failed: %w", err)
	}

	duration := time.Since(start).Milliseconds()

	return TaskResult{
		TaskID:              task.TaskID,
		WorkerName:          workerName,
		Result:              processed,
		ProcessingDurationMs: duration,
		CompletedAt:         time.Now(),
	}, nil
}

// transformData reverses and uppercases the input string,
// mirroring WorkerThread.transformData().
func transformData(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("data must not be empty")
	}
	runes := []rune(raw)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return strings.ToUpper(string(runes)), nil
}
