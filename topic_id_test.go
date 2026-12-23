package main

import (
	"strings"
	"testing"
)

// The text form must be the one Kafka uses, so that the ID in the name of a
// folder reads the same as the ID a client prints.
func TestTopicIDAsText(t *testing.T) {
	cases := []struct {
		id   topicID
		text string
	}{
		{topicID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, "AAECAwQFBgcICQoLDA0ODw"},
		{topicID{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, "_____________________w"},
		{topicID{0xfb, 0xef, 0xbe, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1}, "----AAAAQACAAAAAAAAAAQ"},
	}
	for _, c := range cases {
		if got := c.id.String(); got != c.text {
			t.Errorf("the ID %v as text: got %q, want %q", c.id, got, c.text)
		}
	}
}

func TestNewTopicIDs(t *testing.T) {
	seen := make(map[topicID]bool)
	for i := 0; i < 2000; i++ {
		id := newTopicID()
		if seen[id] {
			t.Fatalf("the ID %s was made up twice", id)
		}
		seen[id] = true

		text := id.String()
		if len(text) != 22 || strings.Contains(text, "-") {
			t.Errorf("the ID %q should be 22 characters without a \"-\"", text)
		}
		if id[6]>>4 != 4 || id[8]>>6 != 2 {
			t.Errorf("the ID %v does not carry the marks of a random ID", id)
		}
	}
}
