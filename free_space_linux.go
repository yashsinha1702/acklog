package main

import "syscall"

// freeSpace returns how many more bytes fit on the disk with this folder. Linux knows that
// without asking the disk, so nobody has to wait here if the disk hangs.
func freeSpace(dir string) (bytes float64, known bool) {
	var disk syscall.Statfs_t
	if err := syscall.Statfs(dir, &disk); err != nil {
		return 0, false
	}
	return float64(disk.Bavail) * float64(disk.Frsize), true
}
