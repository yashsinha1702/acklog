package main

import (
	"strings"
	"testing"
)

// The text form must be the one Kafka uses, so that an ID in a file here
// reads the same as the ID a client prints.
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
		if got, err := parseTopicID(c.text); err != nil || got != c.id {
			t.Errorf("the text %q as an ID: got %v and error %v, want %v", c.text, got, err, c.id)
		}
	}
}

func TestParseTopicIDRefusesOtherText(t *testing.T) {
	for _, text := range []string{
		"",
		"orders",
		"AAECAwQFBgcICQoLDA0OD",                // 21 characters
		"AAECAwQFBgcICQoLDA0ODw8",              // 23 characters
		"AAECAwQFBgcICQoLDA0ODw==",             // padded at the end, which Kafka does not do
		"AAECAwQFBgcICQoLDA0OD+",               // "+" belongs to the other kind of base64
		"AAECAwQF gcICQoLDA0ODw",               // a space
		"AAAAAAAAAAAAAAAAAAAAAA",               // all zeroes: the ID that means "no ID"
		"00010203-0405-0607-0809-0a0b0c0d0e0f", // the same 16 bytes written as hexadecimal
	} {
		if id, err := parseTopicID(text); err == nil {
			t.Errorf("%q was read as the topic ID %s", text, id)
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
		if back, err := parseTopicID(text); err != nil || back != id {
			t.Errorf("the ID %q read back: got %v and error %v", text, back, err)
		}
	}
}
