package main

import (
	"fmt"
	"io"
	"strconv"
	"time"
)

// This is what one gets to see: a line every second, and in the end how long the messages of the
// whole run had to wait.

func (l *load) printBeginning(out io.Writer) {
	rate := strconv.FormatFloat(l.rate, 'f', -1, 64)
	if whole := int64(l.rate); l.rate == float64(whole) {
		rate = withCommas(whole)
	}
	who := several(l.partitions, "consumer")
	if l.workers > 0 {
		who = "a share group with " + several(l.workers, "worker")
	}
	fmt.Fprintf(out, "%s messages a second for %v, with %s each\n", rate, l.lasts, several(l.size, "byte"))
	fmt.Fprintf(out, "from %s to %s of the topic %s, and from there to %s\n\n", several(l.clients, "client"), several(l.partitions, "partition"), l.topic, who)
	fmt.Fprintf(out, "%7s  %-40s   %s\n", "", "until messages were stored", "until a consumer had them")
	const four = "%10s%10s%10s%10s"
	fmt.Fprintf(out, "%7s"+four+"  "+four+"\n", "time", "messages", "half", "99%", "longest", "messages", "half", "99%", "longest")
}

// printLine says what has happened since the last line.
func (l *load) printLine(out io.Writer, at time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if at > l.lasts && l.stored.now.number+l.received.now.number == 0 && l.trouble == "" {
		return // the last messages were in the line before
	}
	fmt.Fprintf(out, "%7v%s  %s  %s\n", at, l.stored.now.inLine(), l.received.now.inLine(), l.trouble)
	l.stored.now, l.received.now, l.trouble = waits{}, waits{}, ""
}

func (w *waits) inLine() string {
	return fmt.Sprintf("%10s%10s%10s%10s", withCommas(w.number), w.inWords(0.5), w.inWords(0.99), w.inWords(1))
}

// printResult says how it was for all messages together.
func (l *load) printResult(out io.Writer) {
	const row = "%-32s%10s%10s%10s%10s%10s\n"
	fmt.Fprintf(out, "\n"+row, "all "+withCommas(l.messages.Load())+" messages", "half", "90%", "99%", "99.9%", "longest")
	print := func(name string, w *waits) {
		fmt.Fprintf(out, row, name, w.inWords(0.5), w.inWords(0.9), w.inWords(0.99), w.inWords(0.999), w.inWords(1))
	}
	print("until they were stored", &l.stored.all)
	print("until a consumer had them", &l.received.all)
	print("the requests alone", &l.requests)

	fmt.Fprintln(out)
	if l.notStored+l.lost+l.again == 0 {
		fmt.Fprintln(out, "Every message was stored, and a consumer got it once.")
	}
	if l.notStored > 0 {
		fmt.Fprintf(out, "Could not be stored: %s.\n", several(l.notStored, "message"))
	}
	if l.lost > 0 {
		fmt.Fprintf(out, "LOST, although a broker had said that it is stored: %s.\n", several(l.lost, "message"))
	}
	if l.again > 0 {
		fmt.Fprintf(out, "Came more than once: %s.\n", several(l.again, "message"))
	}
	fmt.Fprintf(out, "This program woke up too late itself, by %s half of the times, and by %s at most. That is not counted.\n",
		l.late.inWords(0.5), l.late.inWords(1))
}

// inWords returns the time within which this share of the messages was done, the way people
// write it: 0.71 ms, 12.3 ms, 1.24 s.
func (w *waits) inWords(share float64) string {
	if w.number == 0 {
		return "-"
	}
	switch ms := w.within(share).Seconds() * 1000; {
	case ms < 10:
		return fmt.Sprintf("%.2f ms", ms)
	case ms < 100:
		return fmt.Sprintf("%.1f ms", ms)
	case ms < 1000:
		return fmt.Sprintf("%.0f ms", ms)
	case ms < 100_000:
		return fmt.Sprintf("%.2f s", ms/1000)
	default:
		return fmt.Sprintf("%.0f s", ms/1000)
	}
}

// withCommas writes a big number so that one can read it: 1,250,000.
func withCommas(number int64) string {
	text := strconv.FormatInt(number, 10)
	for i := len(text) - 3; i > 0; i -= 3 {
		text = text[:i] + "," + text[i:]
	}
	return text
}

func several(count int, what string) string {
	if count == 1 {
		return "1 " + what
	}
	return withCommas(int64(count)) + " " + what + "s"
}
