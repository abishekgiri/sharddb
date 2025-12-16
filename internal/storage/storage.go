package storage

import (
	"io/ioutil"
	"os"
	"sync"
)

// Storage defines the interface for persisting Raft state.
type Storage interface {
	// SaveStateAndSnapshot saves both Raft state and the snapshot.
	// If snapshot is nil, it only updates the state.
	SaveStateAndSnapshot(state []byte, snapshot []byte) error

	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
}

// FileStorage implements Storage using a file.
type FileStorage struct {
	mu       sync.Mutex
	filepath string
}

func NewFileStorage(filepath string) *FileStorage {
	return &FileStorage{
		filepath: filepath,
	}
}

func (fs *FileStorage) SaveStateAndSnapshot(state []byte, snapshot []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	// Write snapshot first (Safe if we crash: we have extra data in old log)
	if len(snapshot) > 0 {
		snapPath := fs.filepath + ".snap"
		tmpSnap := snapPath + ".tmp"
		if err := ioutil.WriteFile(tmpSnap, snapshot, 0644); err != nil {
			return err
		}
		if err := os.Rename(tmpSnap, snapPath); err != nil {
			return err
		}
	}

	// Write state (Truncated Log acts as commit of the snapshot op)
	tmp := fs.filepath + ".tmp"
	if err := ioutil.WriteFile(tmp, state, 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp, fs.filepath); err != nil {
		return err
	}
	return nil
}

func (fs *FileStorage) ReadState() ([]byte, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	data, err := ioutil.ReadFile(fs.filepath)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return data, err
}

func (fs *FileStorage) ReadSnapshot() ([]byte, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	data, err := ioutil.ReadFile(fs.filepath + ".snap")
	if os.IsNotExist(err) {
		return nil, nil
	}
	return data, err
}

// PersistentState holds the Raft state that needs to be saved.
type PersistentState struct {
	CurrentTerm int
	VotedFor    string
	Log         []interface{} // To be defined elsewhere or marshaled as generic
}

// MemoryStorage implements Storage in memory for testing.
type MemoryStorage struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{}
}

func (ms *MemoryStorage) SaveStateAndSnapshot(state []byte, snapshot []byte) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	ms.state = make([]byte, len(state))
	copy(ms.state, state)

	if len(snapshot) > 0 {
		ms.snapshot = make([]byte, len(snapshot))
		copy(ms.snapshot, snapshot)
	}
	return nil
}

func (ms *MemoryStorage) ReadState() ([]byte, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.state, nil
}

func (ms *MemoryStorage) ReadSnapshot() ([]byte, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.snapshot, nil
}
