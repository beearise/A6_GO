package main

import (
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

// ── Configuration ─────────────────────────────────────────────────────────────
const (
	numTasks      = 20
	numWorkers    = 4
	queueCapacity = 10
	maxDelayMs    = 500
	outputFile    = "results.txt"
)

func main() {
	configureLogging()

	log.Println("[INFO]  === Data Processing System Starting ===")
	log.Printf("[INFO]  Tasks: %d | Workers: %d | Queue capacity: %d",
		numTasks, numWorkers, queueCapacity)

	// ── Shared resources ──────────────────────────────────────────────────────
	taskQueue := NewTaskQueue(queueCapacity)

	resultStore, err := NewResultStore(outputFile)
	if err != nil {
		log.Fatalf("[FATAL] Could not open result store: %v", err)
	}
	defer func() {
		// defer ensures the file is closed even if the program exits early
		if closeErr := resultStore.Close(); closeErr != nil {
			log.Printf("[ERROR] Failed to close result store: %v", closeErr)
		}
	}()

	// ── Launch worker goroutines ───────────────────────────────────────────────
	// sync.WaitGroup mirrors ExecutorService.awaitTermination() in Java —
	// main blocks at wg.Wait() until every worker goroutine calls wg.Done().
	var wg sync.WaitGroup

	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		workerName := fmt.Sprintf("Worker-%d", i)
		go runWorker(workerName, taskQueue, resultStore, &wg)
	}

	// ── Produce tasks on the main goroutine ───────────────────────────────────
	rng := rand.New(rand.NewSource(42))
	sampleData := []string{
		"alpha", "bravo", "charlie", "delta", "echo",
		"foxtrot", "golf", "hotel", "india", "juliet",
		"kilo", "lima", "mike", "november", "oscar",
		"papa", "quebec", "romeo", "sierra", "tango",
	}

	for i := 1; i <= numTasks; i++ {
		data := sampleData[(i-1)%len(sampleData)]
		delay := 50 + rng.Intn(maxDelayMs)
		task := Task{TaskID: i, Data: data, ProcessingTimeMs: delay}

		// AddTask blocks if the channel is full — same behaviour as Java's addTask()
		if err := taskQueue.AddTask(task); err != nil {
			log.Printf("[ERROR] Failed to enqueue Task #%d: %v", i, err)
			break
		}
		log.Printf("[INFO]  Enqueued Task #%d (%s, delay=%dms)", i, data, delay)
	}

	// Closing the channel signals workers that no more tasks are coming.
	// Workers exit their range loop cleanly — mirrors executor.shutdown() in Java.
	taskQueue.Close()
	log.Println("[INFO]  All tasks enqueued. Waiting for workers to finish...")

	// ── Wait with timeout ─────────────────────────────────────────────────────
	// Go has no built-in awaitTermination, so we use a done channel + select.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Println("[INFO]  All workers finished normally.")
	case <-time.After(30 * time.Second):
		log.Println("[WARN]  Workers did not finish within 30s timeout.")
	}

	// ── Summary ───────────────────────────────────────────────────────────────
	log.Println("[INFO]  === Processing Complete ===")
	log.Printf("[INFO]  Total results stored: %d", resultStore.Count())
	log.Printf("[INFO]  Results written to: %s", outputFile)

	fmt.Println("\n--- All Results ---")
	for _, r := range resultStore.GetResults() {
		fmt.Println(r)
	}
}

// configureLogging sets up a consistent log format with timestamps.
// Mirrors DataProcessingSystem.configureLogging() in Java.
func configureLogging() {
	log.SetOutput(os.Stdout)
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix("")
}
