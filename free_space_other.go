//go:build !linux

package main

// Every system has its own way to ask for this. Here the broker only knows the one of Linux.
func freeSpace(dir string) (bytes float64, known bool) { return 0, false }
