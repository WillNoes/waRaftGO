package waraft

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

// durableState is the part of the server state that must survive restarts:
// the current term, the vote cast in it and any disable reason.
type durableState struct {
	CurrentTerm   Term   `json:"current_term"`
	VotedFor      string `json:"voted_for,omitempty"`
	DisableReason string `json:"disable_reason,omitempty"`
}

type durableFile struct {
	CRC   uint32       `json:"crc"`
	State durableState `json:"state"`
}

const stateFileName = "state"

var errNoState = errors.New("waraft: no durable state")

func loadDurableState(dir string) (durableState, error) {
	b, err := os.ReadFile(filepath.Join(dir, stateFileName))
	if errors.Is(err, os.ErrNotExist) {
		return durableState{}, errNoState
	}
	if err != nil {
		return durableState{}, err
	}
	var f durableFile
	if err := json.Unmarshal(b, &f); err != nil {
		return durableState{}, err
	}
	body, _ := json.Marshal(f.State)
	if crc32.ChecksumIEEE(body) != f.CRC {
		return durableState{}, fmt.Errorf("waraft: durable state CRC mismatch")
	}
	return f.State, nil
}

// storeDurableState writes the state atomically (write temp, fsync, rename).
func storeDurableState(dir string, st durableState) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	body, _ := json.Marshal(st)
	b, _ := json.Marshal(durableFile{CRC: crc32.ChecksumIEEE(body), State: st})
	path := filepath.Join(dir, stateFileName)
	tmp := path + ".temp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
