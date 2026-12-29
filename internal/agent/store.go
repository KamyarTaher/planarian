package agent

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"planarian/internal/handover"
	"planarian/internal/slots"
)

// record is what a shard writes down: which machine it is, what it owns, and
// how far a split has come. A copy of the machine has a copy of it, and knows
// by the machine's id that it is about somebody else.
type record struct {
	Machine string        `json:"machine"`
	Cluster string        `json:"cluster"`
	Shard   string        `json:"shard"`
	Owns    []slots.Claim `json:"owns"`
	Split   *splitRecord  `json:"split,omitempty"`
	// Born is the split by which the machine came to be a shard. It stays when
	// Split is already about the next one: the parent may still be asking.
	Born string       `json:"born,omitempty"`
	Map  slots.Shared `json:"map"`
}

// splitRecord is what is written of a split.
type splitRecord struct {
	ID     string        `json:"id"`
	Moving slots.Set     `json:"moving"`
	Epoch  uint64        `json:"epoch"`
	Mark   handover.Mark `json:"mark"`
	Child  slots.Node    `json:"child"`
	Offset int64         `json:"offset"`
}

func (r record) owned() (set slots.Set) {
	for _, claim := range r.Owns {
		set = set.Or(claim.Slots)
	}
	return set
}

// store keeps the record in a file with room for two. Each write goes over the
// older one and is counted, so that a write cut short leaves the newer one
// whole. The file never changes its size, which makes a write one flush of the
// disk and no more: shards wait for it while slots are handed over.
type store struct{ path string }

const (
	storeMagic = "planaria"
	storeHead  = 8 + 8 + 4 + sha256.Size
	storeRoom  = 256 << 10
)

// readStored reads one of the two, and gives its count, or 0 when it is not whole.
func readStored(data []byte) (count uint64, r record) {
	if len(data) < storeHead || string(data[:8]) != storeMagic {
		return 0, record{}
	}
	size := int(binary.LittleEndian.Uint32(data[16:]))
	if size > len(data)-storeHead {
		return 0, record{}
	}
	text := data[storeHead : storeHead+size]
	if sum := sha256.Sum256(append(append([]byte(nil), data[8:20]...), text...)); !bytes.Equal(sum[:], data[20:storeHead]) {
		return 0, record{}
	}
	if json.Unmarshal(text, &r) != nil {
		return 0, record{}
	}
	return binary.LittleEndian.Uint64(data[8:]), r
}

// read gives the newest whole record.
func (s store) read() (record, bool, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return record{}, false, nil
	}
	if err != nil {
		return record{}, false, err
	}
	if len(data) != 2*storeRoom {
		return record{}, false, fmt.Errorf("%s is no record of a shard", s.path)
	}
	countA, a := readStored(data[:storeRoom])
	countB, b := readStored(data[storeRoom:])
	switch {
	case countA == 0 && countB == 0:
		return record{}, false, fmt.Errorf("%s has no whole record", s.path)
	case countA > countB:
		return a, true, nil
	}
	return b, true, nil
}

// write puts the record on the disk and comes back once it is there.
func (s store) write(r record) error {
	text, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if storeHead+len(text) > storeRoom {
		return fmt.Errorf("the record is %d bytes long", len(text))
	}
	file, err := os.OpenFile(s.path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		if err = s.create(); err == nil {
			file, err = os.OpenFile(s.path, os.O_RDWR, 0)
		}
	}
	if err != nil {
		return err
	}
	defer file.Close()
	var counts [2]uint64
	for i := range counts {
		data := make([]byte, storeRoom)
		if _, err := file.ReadAt(data, int64(i)*storeRoom); err != nil {
			return err
		}
		counts[i], _ = readStored(data)
	}
	older := 0
	if counts[0] > counts[1] {
		older = 1
	}
	data := append(make([]byte, 0, storeHead+len(text)), storeMagic...)
	data = binary.LittleEndian.AppendUint64(data, max(counts[0], counts[1])+1)
	data = binary.LittleEndian.AppendUint32(data, uint32(len(text)))
	sum := sha256.Sum256(append(append([]byte(nil), data[8:20]...), text...))
	data = append(append(data, sum[:]...), text...)
	if _, err := file.WriteAt(data, int64(older)*storeRoom); err != nil {
		return err
	}
	return flush(file)
}

// create makes the file at its full size, all of it written once.
func (s store) create() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	next := s.path + ".new"
	if err := os.WriteFile(next, make([]byte, 2*storeRoom), 0o600); err != nil {
		return err
	}
	file, err := os.OpenFile(next, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = errors.Join(file.Sync(), file.Close(), os.Rename(next, s.path))
	if err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}
