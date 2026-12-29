package agent

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"planarian/internal/resp"
)

// recorder keeps the newest requests in memory. A copy of the machine has them
// in its own memory, and can do them again: nothing is sent to it.
//
// It fills one half of its room and then the other, so that at least half of
// what fits is always there, whole and in order.
type recorder struct {
	on      atomic.Bool
	mu      sync.Mutex
	halves  [2][]byte
	current int
	first   time.Time
}

const recordHead = 8 + 4 + 2 + 4

// request is one recorded request.
type request struct {
	At      time.Duration
	Session uint32
	Slot    uint16
	Raw     []byte
}

// limit starts over with so much room, or stops when it is none.
func (r *recorder) limit(bytes int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.on.Store(bytes > 0)
	for i := range r.halves {
		r.halves[i] = make([]byte, 0, max(bytes, 0)/2)
	}
	r.current, r.first = 0, time.Now()
}

func (r *recorder) add(session uint32, c *resp.Command, slot int) {
	if !r.on.Load() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	half := r.halves[r.current]
	if len(half)+recordHead+len(c.Raw) > cap(half) {
		if recordHead+len(c.Raw) > cap(half) {
			return
		}
		r.current = 1 - r.current
		half = r.halves[r.current][:0]
	}
	half = binary.LittleEndian.AppendUint64(half, uint64(time.Since(r.first)))
	half = binary.LittleEndian.AppendUint32(half, session)
	half = binary.LittleEndian.AppendUint16(half, uint16(slot))
	half = binary.LittleEndian.AppendUint32(half, uint32(len(c.Raw)))
	r.halves[r.current] = append(half, c.Raw...)
}

// requests gives what is recorded, the oldest first.
func (r *recorder) requests() (out []request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, half := range [][]byte{r.halves[1-r.current], r.halves[r.current]} {
		for len(half) > recordHead {
			size := int(binary.LittleEndian.Uint32(half[14:]))
			out = append(out, request{
				At:      time.Duration(binary.LittleEndian.Uint64(half)),
				Session: binary.LittleEndian.Uint32(half[8:]),
				Slot:    binary.LittleEndian.Uint16(half[12:]),
				Raw:     half[recordHead : recordHead+size : recordHead+size],
			})
			half = half[recordHead+size:]
		}
	}
	return out
}
