package main

// The journal on the disk. What the journal is good for is in journal.go.
//
// It is a chain of files, and each file is named after the first change in it:
//
//	data/
//	  orders-U0y8XYjNSeSI0zgHnZabaA/
//	    0.log
//	  ~checkpoint
//	  ~journal-00000000000000005000
//	  ~vote
//
// A change in a file is one entry:
//
//	bytes  what
//	4      how many bytes follow
//	4      checksum (CRC-32C) of the rest
//	8      the number of the change; they are counted from 1
//	8      the term of the leader that added it (raft.go)
//	...    the change: one byte for its kind, then its fields (storage.go).
//	       Every new leader begins with a change that is empty
//
// # Changes that are replaced
//
// With several brokers it can turn out that the last changes of a broker do not
// count: another broker leads now, and has something else in their place. The
// new ones are written at the end of the file, like any others. So whoever
// reads the file has to know this rule: a change takes the place of an earlier
// one with the same number, and everything that came after that one is gone
// too.
//
// # The next file
//
// When a file has become long, the broker makes a checkpoint (checkpoint.go),
// and the journal goes on in a new file. The new file has everything that is
// not in the checkpoint. If there are changes already that do not count yet,
// they are copied into it. So once the disk has the checkpoint, the broker does
// not need the old file any more.
//
// It deletes the old file then, if there are no other brokers. If there are, it
// keeps one old file. Another broker may be a little slower, and still need
// something from there.
//
// # After a copy
//
// When a broker gets a copy (copy.go), its journal goes on after a change that it
// has never seen. So there is a gap, and none of the old files is of any use. The
// new one is made under another name first:
//
//	~journal-00000000000000007000~new
//
// It gets its real name when the disk has the checkpoint of the copy. If the
// broker is stopped before that, it goes by the old checkpoint and the old files,
// and this one is in nobody's way. If it is stopped after that, open finds the
// file and gives it its name.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// The name of a topic cannot contain "~", so none of these files can be taken
// for a topic's folder.
const journalFilePrefix = "~journal-"

// journalFiles is the chain of files that the journal is in.
type journalFiles struct {
	dir         string
	syncWrites  bool                 // whether to wait for the disk
	waitForDisk func(*os.File) error // syncs a file; tests put their own in its place
	keepOld     int                  // how many old files are kept for other brokers

	file   *os.File // the last file in the chain, the one that is written to
	first  int64    // the first change in it, which is its name
	size   int64    // how many bytes it has
	unsafe bool     // something was written that no sync has covered yet, see makeSafe
	last   entry    // the last change in the journal, only with its number and its term
	buffer []byte   // what write writes; kept so that the next time can use the memory again
}

func newJournalFiles(dir string, syncWrites bool) *journalFiles {
	return &journalFiles{dir: dir, syncWrites: syncWrites, waitForDisk: syncFile}
}

// ---- writing ----

// write adds changes to the end of the journal. It does not wait for the disk,
// that is what makeSafe is for.
//
// Some of the changes may have been written before. If the last change in the
// file is among them, then so are all changes before it, and only the rest is
// written.
func (f *journalFiles) write(entries []entry) error {
	if len(entries) > 0 {
		i := f.last.number - entries[0].number
		if i >= 0 && i < int64(len(entries)) && entries[i].term == f.last.term {
			entries = entries[i+1:]
		}
	}
	if len(entries) == 0 {
		return nil
	}
	f.buffer = f.buffer[:0]
	for _, e := range entries {
		f.buffer = appendEntry(f.buffer, e)
		f.last = entry{number: e.number, term: e.term}
	}
	if _, err := writeAt(f.file, f.buffer, f.size); err != nil {
		return err
	}
	f.size += int64(len(f.buffer))
	f.unsafe = true
	return nil
}

// makeSafe waits until the disk has everything that is in the journal. With
// -fsync=false the broker was told not to wait, and makeSafe does nothing.
func (f *journalFiles) makeSafe() error {
	if !f.syncWrites || !f.unsafe {
		return nil
	}
	if err := f.waitForDisk(f.file); err != nil {
		return err
	}
	f.unsafe = false
	return nil
}

// goOn lets the journal go on in a new file, after the change with the given
// number. These are the changes after that one that there are already.
//
// The change with that number has been carried out. So the disk has the old
// file up to there, unless the broker was told not to wait for it, and a power
// cut cannot leave a gap between the two files.
//
// There cannot be a file with the new name yet. If there is one after all, it
// may be something that somebody needs, so goOn leaves it alone and fails.
func (f *journalFiles) goOn(after int64, entries []entry) error {
	path := f.pathOf(after + 1)
	if exists(path) {
		return fmt.Errorf("%s should be a new file of the journal, and it is there already", path)
	}
	var contents []byte
	for _, e := range entries {
		contents = appendEntry(contents, e)
	}
	// The file gets its name when it is whole. Otherwise a broker that is killed
	// in the middle of this would have promised to keep changes, and not find
	// them any more.
	if err := replaceFile(path, contents, f.syncWrites); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	f.close()
	f.file, f.first, f.size, f.unsafe = file, after+1, int64(len(contents)), false
	return nil
}

// startFrom lets the journal go on after a copy of everything up to this change.
// store puts the checkpoint of the copy on the disk, and with that everything is
// decided. What is in the old files does not matter any more.
func (f *journalFiles) startFrom(change entry, store func() error) error {
	old, err := f.list()
	if err != nil {
		return err
	}
	path := f.pathOf(change.number + 1)
	if err := writeFile(unfinished(path), nil, true); err != nil {
		return err
	}
	if err := syncDir(f.dir); err != nil {
		return err
	}
	if err := store(); err != nil {
		return err
	}
	if err := finishFile(path, true); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	f.close()
	f.file, f.first, f.size, f.unsafe = file, change.number+1, 0, false
	f.last = entry{number: change.number, term: change.term}

	for _, first := range old {
		if err := os.Remove(f.pathOf(first)); err != nil {
			log.Printf("deleting an old file of the journal: %v", err) // this does no harm
		}
	}
	return nil
}

// deleteOld deletes the files that nobody needs any more, now that there is a
// checkpoint after the change with the given number. It returns the first
// change in the oldest file that is left.
func (f *journalFiles) deleteOld(checkpoint int64) (oldest int64) {
	files, err := f.list()
	needed := slices.Index(files, checkpoint+1)
	for len(files) > 0 && needed > f.keepOld && err == nil {
		if err = os.Remove(f.pathOf(files[0])); err == nil {
			files, needed = files[1:], needed-1
		}
	}
	if err != nil {
		// This does no harm. The broker tries again after the next checkpoint.
		log.Printf("deleting an old file of the journal: %v", err)
	}
	if len(files) == 0 {
		return 0
	}
	return files[0]
}

func (f *journalFiles) close() {
	if f.file != nil {
		f.file.Close()
	}
}

// ---- reading, when the broker starts ----

// open reads the journal. checkpoint is the last change that is in the
// checkpoint, as far as that is known: its number and its term. Without a
// checkpoint it is "change 0 of term 0".
//
// What open returns begins with a change that has been carried out already, see
// remembered. The files stay as they are. It is cutOff that tidies up, when
// everything else is fine too.
func (f *journalFiles) open(checkpoint entry) ([]entry, error) {
	path := f.pathOf(checkpoint.number + 1)
	if !exists(path) && exists(unfinished(path)) {
		// See "After a copy". The broker was stopped just before the end of it.
		if err := finishFile(path, true); err != nil {
			return nil, err
		}
	}
	files, err := f.list()
	if err != nil {
		return nil, err
	}
	needed := slices.Index(files, checkpoint.number+1)
	if needed == -1 {
		return nil, fmt.Errorf("%s is missing: the file with the changes since the last checkpoint", path)
	}

	entries := f.readOld(files[:needed], checkpoint)
	for i, first := range files[needed:] {
		if last := entries[len(entries)-1].number; first > last+1 {
			if err := f.dropFiles(last, files[needed+i:]); err != nil {
				return nil, err
			}
			break
		}
		// If there is anything after the checkpoint in the file before, it is in
		// this one, too.
		entries = entries[:first-entries[0].number]
		if entries, err = f.read(first, entries); err != nil {
			return nil, err
		}
		// The last changes may have been written just before the broker stopped,
		// without the disk ever confirming them. Wait for that now, before
		// anyone is told about them.
		if err := f.waitForDisk(f.file); err != nil {
			return nil, err
		}
	}
	last := entries[len(entries)-1]
	f.last = entry{number: last.number, term: last.term}
	return entries, nil
}

// readOld reads the file from before the checkpoint that was kept for other
// brokers. This broker does not need it. So if anything is wrong with the file,
// the journal begins with the checkpoint.
func (f *journalFiles) readOld(old []int64, checkpoint entry) []entry {
	if f.keepOld > 0 && len(old) > 0 {
		entries, err := f.read(old[len(old)-1], nil)
		if err == nil && len(entries) > 0 {
			i := checkpoint.number - entries[0].number
			if i >= 0 && i < int64(len(entries)) && entries[i].term == checkpoint.term {
				entries[0].change = nil // see remembered
				return entries[:i+1]
			}
		}
	}
	return []entry{checkpoint}
}

// read adds the changes in one file to those from the file before it, up to the
// last whole one. It leaves the file open to be written to.
func (f *journalFiles) read(first int64, entries []entry) ([]entry, error) {
	file, err := os.OpenFile(f.pathOf(first), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	f.close() // the file before this one
	f.file, f.first, f.size = file, first, 0

	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	contents := bufio.NewReaderSize(file, 1024*1024)
	for {
		e, found, err := readEntry(contents, stat.Size()-f.size)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", file.Name(), err)
		}
		if !found || !goesOn(entries, e, first) {
			return entries, nil
		}
		if len(entries) > 0 {
			entries = entries[:e.number-entries[0].number] // see "Changes that are replaced"
		}
		entries = append(entries, e)
		f.size += entrySize(e)
	}
}

// goesOn says whether a change can come next in a file that begins with the
// given one. If not, it was never meant to be there. It may be what is left of
// something older, after a piece of the file was cut off and then the power
// went out.
func goesOn(entries []entry, e entry, first int64) bool {
	if len(entries) == 0 || e.number == entries[0].number {
		return e.number == first // there is no change before it to compare with
	}
	before := e.number - 1 - entries[0].number // where the change before it is
	return e.number >= first && before < int64(len(entries)) && e.term >= entries[before].term
}

// tidyUp is called when the broker has everything that it needs from the files,
// and all is well. It removes what is of no use any more.
func (f *journalFiles) tidyUp(checkpoint int64) error {
	if err := f.cutOff(); err != nil {
		return err
	}
	f.deleteOld(checkpoint)
	return syncDir(f.dir)
}

// cutOff removes what comes after the last whole change in the last file.
//
// If the broker was stopped while it was writing, the file ends with a piece
// of a change. Nobody was told that this change was stored. A change with a
// wrong checksum is cut off too, together with everything after it, because
// its length may be wrong as well.
func (f *journalFiles) cutOff() error {
	stat, err := f.file.Stat()
	if err != nil || stat.Size() == f.size {
		return err
	}
	log.Printf("%s: the bytes after position %d are not a whole change, removing the last %d bytes",
		f.file.Name(), f.size, stat.Size()-f.size)
	return f.file.Truncate(f.size)
}

// dropFiles is called when the next file does not go on where the last one
// ends, because the last one has lost its end.
//
// A power cut can do that if the broker does not wait for the disk: the
// journal goes on in a new file, and the disk does not have all of the old one
// yet. The new file is of no use then, because changes before it are lost.
//
// If the broker does wait for the disk, a power cut cannot do that. Then
// changes that somebody relies on are damaged, and a person has to look at it.
// The files stay as they are.
func (f *journalFiles) dropFiles(last int64, files []int64) error {
	if f.syncWrites {
		return fmt.Errorf("%s ends with change %d, and the next file starts with change %d: the disk has damaged the journal. "+
			"If the broker ran with -fsync=false and the power was cut, start it with -fsync=false once more: it then goes on without the changes that are lost",
			f.file.Name(), last, files[0])
	}
	for _, first := range files {
		log.Printf("%s: changes before this file are lost, so the file is of no use and is deleted", f.pathOf(first))
		if err := os.Remove(f.pathOf(first)); err != nil {
			return err
		}
	}
	return nil
}

// ---- files and entries ----

// pathOf returns the path of the file that starts with the given change.
func (f *journalFiles) pathOf(first int64) string {
	return filepath.Join(f.dir, fmt.Sprintf("%s%020d", journalFilePrefix, first))
}

// pathWith returns the path of the file with the given change in it.
func (f *journalFiles) pathWith(number int64) string {
	files, _ := f.list()
	i := len(files) - 1
	for i > 0 && files[i] > number {
		i--
	}
	return f.pathOf(files[max(i, 0)])
}

// list returns the files of the journal in order, each as the number of its
// first change.
func (f *journalFiles) list() ([]int64, error) {
	found, err := os.ReadDir(f.dir)
	if err != nil {
		return nil, err
	}
	var files []int64
	for _, file := range found {
		number, isJournal := strings.CutPrefix(file.Name(), journalFilePrefix)
		first, err := strconv.ParseInt(number, 10, 64)
		if isJournal && err == nil {
			files = append(files, first)
		}
	}
	slices.Sort(files)
	return files, nil
}

// entryHeaderSize is what stands in front of every change: 4 bytes for the
// length, 4 for the checksum, 8 for the number and 8 for the term.
const entryHeaderSize = 24

func entrySize(e entry) int64 {
	return entryHeaderSize + int64(len(e.change))
}

// appendEntry adds an entry to a list of entries.
func appendEntry(list []byte, e entry) []byte {
	start := len(list)
	list = binary.BigEndian.AppendUint32(list, uint32(entrySize(e)-4))
	list = append(list, 0, 0, 0, 0) // the checksum, see below
	list = binary.BigEndian.AppendUint64(list, uint64(e.number))
	list = binary.BigEndian.AppendUint64(list, uint64(e.term))
	list = append(list, e.change...)
	binary.BigEndian.PutUint32(list[start+4:], crc32.Checksum(list[start+8:], crc32c))
	return list
}

// readEntry reads one entry. left is how many bytes there are from here to the
// end of the file. If those do not start with a whole, undamaged entry, found
// is false.
func readEntry(contents io.Reader, left int64) (e entry, found bool, err error) {
	if left < entryHeaderSize {
		return entry{}, false, nil
	}
	header := make([]byte, entryHeaderSize)
	if _, err := io.ReadFull(contents, header); err != nil {
		return entry{}, false, err
	}
	length := int64(binary.BigEndian.Uint32(header[0:4])) + 4 - entryHeaderSize
	if length < 0 || length > left-entryHeaderSize {
		return entry{}, false, nil
	}
	e.number = int64(binary.BigEndian.Uint64(header[8:16]))
	e.term = int64(binary.BigEndian.Uint64(header[16:24]))
	if length > 0 {
		e.change = make([]byte, length)
		if _, err := io.ReadFull(contents, e.change); err != nil {
			return entry{}, false, err
		}
	}
	checksum := crc32.Update(crc32.Checksum(header[8:], crc32c), crc32c, e.change)
	if checksum != binary.BigEndian.Uint32(header[4:8]) {
		return entry{}, false, nil
	}
	return e, true, nil
}

// readOnlyEntry reads a file that has one entry in it, and nothing else. The
// checkpoint and the vote are such files.
func readOnlyEntry(path string) (entry, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return entry{}, err
	}
	e, found, err := readEntry(bytes.NewReader(contents), int64(len(contents)))
	if err != nil || !found || entrySize(e) != int64(len(contents)) {
		// These files are never half written (see replaceFile).
		return entry{}, fmt.Errorf("%s is damaged", path)
	}
	return e, nil
}
