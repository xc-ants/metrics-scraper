//go:build linux || darwin || freebsd

package engine

import "syscall"

func processCPU() (float64, bool) {
	var stats syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &stats) != nil {
		return 0, false
	}
	return float64(stats.Utime.Nano()+stats.Stime.Nano()) / 1e9, true
}
