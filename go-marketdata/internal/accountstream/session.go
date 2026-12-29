// Package accountstream frames normalized read-only captures. The consumer
// independently checks account binding, fixed-point values and history proofs.
package accountstream

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
)

const maxBatch = 8 << 20

var enabled = [...]string{"bulk", "lighter", "entropy_hl", "ondo"}

type batch struct {
	Version  int                `json:"version"`
	Epoch    uint64             `json:"epoch"`
	Seq      uint64             `json:"seq"`
	Accounts [4]json.RawMessage `json:"accounts"`
}

// Session emits one atomic line per complete set of four account captures.
// A reader is a single connection. EOF is always a disconnect, never proof
// of an empty account. The next session requires a new epoch and full replay.
func Session(r io.Reader, w io.Writer, epoch uint64) error {
	if epoch == 0 {
		return errors.New("zero epoch")
	}
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 4096), maxBatch)
	b := batch{Version: 1, Epoch: epoch, Seq: 1}
	i, size := 0, 0
	for s.Scan() {
		size += len(s.Bytes())
		var a struct {
			Snapshot struct {
				Venue string `json:"venue"`
				ID    string `json:"account_id"`
			} `json:"snapshot"`
			Pages   []json.RawMessage `json:"pages"`
			Reports []json.RawMessage `json:"reports"`
			Funding []json.RawMessage `json:"funding"`
		}
		if size > maxBatch || json.Unmarshal(s.Bytes(), &a) != nil || a.Snapshot.Venue != enabled[i] || a.Snapshot.ID == "" || len(a.Pages) == 0 || len(a.Pages) > 64 || a.Reports == nil || a.Funding == nil {
			return errors.New("invalid account capture")
		}
		b.Accounts[i] = append(b.Accounts[i][:0], s.Bytes()...)
		i++
		if i == len(enabled) {
			line, err := json.Marshal(b)
			if err != nil || len(line)+1 > maxBatch {
				return errors.New("invalid batch")
			}
			n, err := w.Write(append(line, '\n'))
			if err != nil {
				return err
			}
			if n != len(line)+1 {
				return io.ErrShortWrite
			}
			b.Seq++
			i, size = 0, 0
		}
	}
	if err := s.Err(); err != nil {
		return err
	}
	if i != 0 || b.Seq == 1 {
		return io.ErrUnexpectedEOF
	}
	return nil
}
