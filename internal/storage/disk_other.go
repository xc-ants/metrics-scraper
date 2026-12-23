//go:build !windows && !linux && !darwin && !freebsd

package storage

import "errors"

func freeBytes(string) (uint64, error) {
	return 0, errors.New("cannot verify migration disk space on this platform")
}
