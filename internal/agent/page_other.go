//go:build !(linux && amd64)

package agent

import "errors"

func openPage() (Moments, error) {
	return nil, errors.New("only an x86-64 machine has the page at a known place")
}
