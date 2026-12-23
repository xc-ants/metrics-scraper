//go:build !windows && !linux && !darwin && !freebsd

package engine

func processCPU() (float64, bool) { return 0, false }
