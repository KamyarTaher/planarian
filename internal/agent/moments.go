package agent

import (
	"context"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Moment is what a machine learns after it stood still.
type Moment uint8

const (
	// Resumed: it is the machine that was captured, and goes on.
	Resumed Moment = iota
	// Carried: it is a machine that started from a capture. It may be a copy,
	// or the same machine woken; init knows which.
	Carried
	// Silent: nothing was heard in time.
	Silent
)

func (m Moment) String() string { return [...]string{"resumed", "carried", "silent"}[m] }

// Moments tells what became of a machine around a capture.
type Moments interface {
	// Watch begins to listen now. The answer comes from the function it gives,
	// which waits.
	Watch() (wait func(context.Context) Moment, err error)
	// Count is how many times the machine was carried so far.
	Count() string
}

// kernel hears it from Virtax's guest module, which writes one line to the
// kernel's log whenever the machine goes on after it stood still, and keeps
// the count of carries in a file.
type kernel struct{ log, restored string }

// VirtaxMoments is Moments in a Virtax machine: from the page the VMM writes,
// or where that cannot be read, from what the guest module logs of it.
func VirtaxMoments() Moments {
	if page, err := openPage(); err == nil {
		return page
	}
	return kernel{log: "/dev/kmsg", restored: "/sys/kernel/virtax/restored"}
}

func (k kernel) Count() string {
	text, err := os.ReadFile(k.restored)
	if err != nil {
		return "unknown"
	}
	count, _, _ := strings.Cut(string(text), " ")
	return count
}

func (k kernel) Watch() (func(context.Context) Moment, error) {
	fd, err := unix.Open(k.log, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if _, err := unix.Seek(fd, 0, unix.SEEK_END); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	return func(ctx context.Context) Moment {
		defer unix.Close(fd)
		line := make([]byte, 8<<10)
		for ctx.Err() == nil {
			n, err := unix.Read(fd, line)
			switch {
			case err == nil:
				if moment, ok := momentIn(string(line[:n])); ok {
					return moment
				}
			case err == unix.EAGAIN:
				fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
				_, _ = unix.Poll(fds, 20)
			case err == unix.EINTR, err == unix.EPIPE:
				// EPIPE: older lines were overwritten; the next read goes on.
			default:
				time.Sleep(time.Millisecond)
			}
		}
		return Silent
	}, nil
}

func momentIn(line string) (Moment, bool) {
	// "6,1234,567890,-;virtax_guest: resumed 2: clock set to ..."
	_, text, ok := strings.Cut(line, ";")
	if !ok {
		return 0, false
	}
	text, ok = strings.CutPrefix(text, "virtax_guest: ")
	if !ok {
		return 0, false
	}
	switch word, _, _ := strings.Cut(text, " "); word {
	case "resumed":
		return Resumed, true
	case "carried":
		return Carried, true
	}
	return 0, false
}
