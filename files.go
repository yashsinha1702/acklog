package main

// Writing a file so that it is still whole after a power cut takes some care.
// This file has the few steps that are needed for it.

import (
	"os"
	"runtime"
)

// writeAndSync creates a file with the given contents and waits for the disk
// to confirm them.
func writeAndSync(path string, contents []byte) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = file.Write(contents)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}

// syncDir waits until the disk has recorded which files a folder holds.
//
// Saving a file's contents is not enough to survive a power cut. A new or
// renamed file also has to be in the folder's own list of files, and that list
// is written to the disk separately.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil // Windows does not offer this for folders
	}
	folder, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer folder.Close()
	return folder.Sync()
}
