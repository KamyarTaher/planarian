package agent

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// page hears of captures where Virtax itself says it: on a page of the
// machine's memory that the VMM writes before the processors run on, and from
// which the guest module takes the clock and the new randomness. A copy's page
// has another sequence from its first instruction on, so there is no moment in
// which a copy could take itself for the original.
//
// The layout is virtax's worker/vmm/src/vm/comeback.rs, version 1.
type page struct{ data []byte }

const (
	pageAt        = 0xd0000
	pageSequence  = 16
	pageKnows     = 96
	pageResumes   = 104
	pageLook      = 50 * time.Microsecond
	knowsResumes  = 1
	pageVersionAt = 8
)

func openPage() (Moments, error) {
	file, err := os.Open("/dev/mem")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := unix.Mmap(int(file.Fd()), pageAt, 4096, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("the page is not mapped: %w", err)
	}
	if string(data[:8]) != "virtaxcb" || binary.LittleEndian.Uint32(data[pageVersionAt:]) != 1 ||
		binary.LittleEndian.Uint32(data[pageKnows:])&knowsResumes == 0 {
		_ = unix.Munmap(data)
		return nil, errors.New("there is no page of Virtax's that this agent can read")
	}
	return page{data}, nil
}

func (p page) at(offset int) uint64 {
	return atomic.LoadUint64((*uint64)(unsafe.Pointer(&p.data[offset])))
}

func (p page) Count() string { return fmt.Sprint(p.at(pageSequence)) }

func (p page) Watch() (func(context.Context) Moment, error) {
	sequence, resumes := p.at(pageSequence), p.at(pageResumes)
	return func(ctx context.Context) Moment {
		for ctx.Err() == nil {
			if p.at(pageSequence) != sequence {
				return Carried
			}
			if p.at(pageResumes) != resumes {
				return Resumed
			}
			time.Sleep(pageLook)
		}
		return Silent
	}, nil
}
