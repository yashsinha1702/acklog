package main

// Writing a file so that it is still whole after a power cut takes some care.
// This file has the few steps that are needed for it.

import (
	"os"
	"path/filepath"
	"runtime"
)

// replaceFile gives a file new contents, in one step: whenever the broker or
// the machine stops, the file has either all of the old contents or all of the
// new ones. When replaceFile returns, the disk has the new ones.
//
// The new contents go into another file, which is then renamed. A rename
// happens in one step.
func replaceFile(path string, contents []byte) error {
	unfinished := path + "~new"
	if err := writeAndSync(unfinished, contents); err != nil {
		return err
	}
	if err := os.Rename(unfinished, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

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

// makeDir makes a folder, and the folders above it if they are missing too.
// When it returns, the disk has all of them.
func makeDir(dir string) error {
	if exists(dir) {
		return nil
	}
	above := filepath.Dir(dir)
	if err := makeDir(above); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return err
	}
	return syncDir(above)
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

// exists says whether there is a file or a folder at a path.
func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
