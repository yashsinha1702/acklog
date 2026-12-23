package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The new contents of a file take the place of the old ones only when they are
// whole. If something goes wrong on the way, the old ones are still there.
func TestReplacingAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	contents := func() string {
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		got := make([]byte, 100)
		n, _ := file.Read(got)
		return string(got[:n])
	}
	for _, want := range []string{"one", "", "three"} {
		if err := replaceFile(path, []byte(want)); err != nil || contents() != want {
			t.Errorf("the file holds %q (error %v), want %q", contents(), err, want)
		}
	}
	if entries, _ := os.ReadDir(filepath.Dir(path)); len(entries) != 1 {
		t.Errorf("something was left behind: %v", entries)
	}

	// Something with the name of the file cannot be replaced: a folder that is
	// not empty.
	folder := filepath.Join(t.TempDir(), "file")
	if err := os.MkdirAll(filepath.Join(folder, "x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := replaceFile(folder, []byte("four")); err == nil {
		t.Errorf("a folder was replaced by a file")
	}

	// The disk is full. Linux has a file that no byte can be written to.
	const fullDisk = "/dev/full"
	if _, err := os.Stat(fullDisk); err != nil {
		t.Skip("the rest needs", fullDisk)
	}
	if err := os.Symlink(fullDisk, path+"~new"); err != nil {
		t.Fatal(err)
	}
	if err := replaceFile(path, []byte("five")); err == nil || contents() != "three" {
		t.Errorf("on a full disk the file holds %q (error %v), want the old contents and an error", contents(), err)
	}
}

// The data folder is made at the first start, wherever it is meant to be.
func TestMakingAFolder(t *testing.T) {
	top := t.TempDir()
	deep := filepath.Join(top, "one", "two", "three")
	for _, when := range []string{"at first", "when it is there already"} {
		if err := makeDir(deep); err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		if stat, err := os.Stat(deep); err != nil || !stat.IsDir() {
			t.Fatalf("%s: there is no folder (error %v)", when, err)
		}
	}

	inTheWay := filepath.Join(top, "file")
	if err := os.WriteFile(inTheWay, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := makeDir(filepath.Join(inTheWay, "data")); err == nil {
		t.Errorf("a folder was made in a file")
	}
}
