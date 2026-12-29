//go:build !linux

package agent

import "os"

func flush(file *os.File) error { return file.Sync() }
