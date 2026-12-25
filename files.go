package main

// Writing a file so that it is still whole after a power cut takes some care.
// This file has the few steps that are needed for it.

import (
	"os"
	"path/filepath"
	"runtime"
)

// syncFile waits until the disk has everything that is in a file. Tests put
// their own in its place.
var syncFile = (*os.File).Sync

// writeAt writes to a file, from a certain position on. Tests put their own in its
// place.
var writeAt = (*os.File).WriteAt

// replaceFile gives a file new contents, in one step: whenever the broker
// stops, the file has either all of the old contents or all of the new ones.
//
// With syncWrites that is also true when the machine stops, and when
// replaceFile returns, the disk has the new contents.
//
// The new contents go into another file, which is then renamed. A rename
// happens in one step.
func replaceFile(path string, contents []byte, syncWrites bool) error {
	if err := writeFile(unfinished(path), contents, syncWrites); err != nil {
		return err
	}
	return finishFile(path, syncWrites)
}

// unfinished returns the name that a file has until it is whole.
func unfinished(path string) string {
	return path + "~new"
}

// finishFile gives a file its name.
func finishFile(path string, syncWrites bool) error {
	if err := os.Rename(unfinished(path), path); err != nil || !syncWrites {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// writeFile creates a file with the given contents. With syncWrites it waits
// for the disk to confirm them.
func writeFile(path string, contents []byte, syncWrites bool) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = file.Write(contents)
	if err == nil && syncWrites {
		err = syncFile(file)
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

// syncDir waits until the disk has recorded which files a folder holds. Tests put
// their own in its place.
//
// Saving a file's contents is not enough to survive a power cut. A new or
// renamed file also has to be in the folder's own list of files, and that list
// is written to the disk separately.
var syncDir = func(dir string) error {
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
