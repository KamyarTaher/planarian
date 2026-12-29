package agent

import (
	"os"

	"golang.org/x/sys/unix"
)

// flush waits until what was written over is on the disk. The file's size and
// place do not change, so that is all there is to wait for.
func flush(file *os.File) error { return unix.Fdatasync(int(file.Fd())) }
