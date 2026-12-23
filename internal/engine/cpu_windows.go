package engine

import "syscall"

func processCPU() (float64, bool) {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, false
	}
	var created, exit, kernel, user syscall.Filetime
	if syscall.GetProcessTimes(h, &created, &exit, &kernel, &user) != nil {
		return 0, false
	}
	seconds := func(v syscall.Filetime) float64 {
		return float64(uint64(v.HighDateTime)<<32|uint64(v.LowDateTime)) / 1e7
	}
	return seconds(kernel) + seconds(user), true
}
