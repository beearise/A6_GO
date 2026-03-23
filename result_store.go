package main

import (
	"fmt"
	"log"
	"os"
	"sync"
)

// ResultStore is a thread-safe container for processed task results.
// It stores results in memory and appends each one to an output file.
// Mirrors ResultStore.java — uses sync.Mutex in place of ReentrantLock.
type ResultStore struct {
	mu             sync.Mutex
	results        []TaskResult
	outputFilePath string
	file           *os.File
}

// NewResultStore opens (or creates) the output file and returns a ResultStore.
func NewResultStore(outputFilePath string) (*ResultStore, error) {
	f, err := os.OpenFile(outputFilePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open result file '%s': %w", outputFilePath, err)
	}
	return &ResultStore{
		outputFilePath: outputFilePath,
		file:           f,
	}, nil
}

// AddResult stores a result in memory and writes it to the output file.
func (rs *ResultStore) AddResult(result TaskResult) {
	rs.mu.Lock()
	defer rs.mu.Unlock()

	rs.results = append(rs.results, result)

	if err := rs.writeToFile(result); err != nil {
		log.Printf("[ERROR] Failed to write result to file '%s': %v", rs.outputFilePath, err)
	}
}

// writeToFile appends a single result line to the open file handle.
// Must be called with rs.mu held.
func (rs *ResultStore) writeToFile(result TaskResult) error {
	_, err := fmt.Fprintln(rs.file, result)
	return err
}

// GetResults returns a snapshot copy of all stored results.
func (rs *ResultStore) GetResults() []TaskResult {
	rs.mu.Lock()
	defer rs.mu.Unlock()

	snapshot := make([]TaskResult, len(rs.results))
	copy(snapshot, rs.results)
	return snapshot
}

// Count returns the number of stored results.
func (rs *ResultStore) Count() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return len(rs.results)
}

// Close flushes and closes the underlying file.
// Use defer in the caller to ensure this always runs.
func (rs *ResultStore) Close() error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.file != nil {
		return rs.file.Close()
	}
	return nil
}
