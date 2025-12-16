package coordinator

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// LogType enum
type LogType string

const (
	LogTypeStart  LogType = "Start"
	LogTypeCommit LogType = "Commit"
	LogTypeAbort  LogType = "Abort"
)

// LogEntry represents a single line in the WAL.
type LogEntry struct {
	Type LogType         `json:"Type"`
	TxID string          `json:"TxID"`
	Ops  json.RawMessage `json:"Ops,omitempty"` // Store raw ops for "Start"
}

// WAL manages the write-ahead log file.
type WAL struct {
	mu   sync.Mutex
	path string
	file *os.File
}

// OpenWAL opens or creates a WAL file.
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{path: path, file: f}, nil
}

// Close closes the WAL file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

// Write appends an entry to the WAL.
func (w *WAL) Write(entry LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	if _, err := w.file.Write(data); err != nil {
		return err
	}
	if _, err := w.file.WriteString("\n"); err != nil {
		return err
	}

	// Sync to ensure durability (mocking Fdatasync for now, or use Sync)
	return w.file.Sync()
}

// Recover reads the WAL and returns all transactions with their last known state.
// Returns map[TxID]LogEntry (where entry contains the Type: Commit/Abort/Start)
func (w *WAL) Recover() (map[string]LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Seek to start
	if _, err := w.file.Seek(0, 0); err != nil {
		return nil, err
	}

	scanner := bufio.NewScanner(w.file)
	state := make(map[string]LogEntry)

	for scanner.Scan() {
		var entry LogEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err != nil {
			// If corrupt line, maybe stop or valid recovery logic?
			// For now, return error.
			return nil, fmt.Errorf("corrupt wal line: %v", err)
		}

		// Update state for this TxID.
		// Start -> initial state
		// Commit/Abort -> final state overrides Start

		// If we already have a final state (Commit/Abort), we shouldn't see Start again ideally,
		// but if we see duplicates (e.g. repeated Commit log?), we keep the "strongest".
		// Actually, standard log semantics: simple overwrite is usually fine if chronological.
		state[entry.TxID] = entry
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return state, nil
}
