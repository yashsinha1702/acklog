package main

import (
	"encoding/json"
	"os"
	"regexp"
	"testing"
)

// The alarms and the charts in the folder monitoring ask for numbers by their names. If one of
// them gets another name here, nothing fails there. The chart is just empty, and the alarm
// never rings again. So all these names have to be on the page of a broker.
func TestTheAlarmsAskForNumbersThatExist(t *testing.T) {
	captureLog(t)
	c, leader := startedCluster(t, 3) // a single broker says nothing about others

	// Only on Linux a broker says how much room there is on its disk.
	onThePage := map[string]bool{"acklog_disk_free_bytes": true}
	for _, found := range regexp.MustCompile(`(?m)^# TYPE (\S+) (\S+)$`).FindAllStringSubmatch(string(c.server(leader).metrics()), -1) {
		name, kind := found[1], found[2]
		if kind == "histogram" {
			onThePage[name+"_bucket"], onThePage[name+"_sum"], onThePage[name+"_count"] = true, true, true
		} else {
			onThePage[name] = true
		}
	}

	for _, path := range []string{"monitoring/alarms.yml", "monitoring/grafana/acklog.json"} {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		names := regexp.MustCompile(`\backlog_[a-z_]+`).FindAllString(string(text), -1)
		if len(names) < 10 {
			t.Errorf("%s only asks for %q, so this test does not mean much", path, names)
		}
		for _, name := range names {
			if !onThePage[name] {
				t.Errorf("%s asks for %s, and no broker has that on its page", path, name)
			}
		}
	}
}

// Grafana does not show a page that it cannot read, and only its log says why.
func TestThePageForGrafanaCanBeRead(t *testing.T) {
	text, err := os.ReadFile("monitoring/grafana/acklog.json")
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Panels []struct {
			ID    int
			Title string
		}
	}
	if err := json.Unmarshal(text, &page); err != nil {
		t.Fatal(err)
	}
	titles := make(map[int]string)
	for _, panel := range page.Panels {
		if other, taken := titles[panel.ID]; taken {
			t.Errorf("%q and %q have the same ID", panel.Title, other)
		}
		titles[panel.ID] = panel.Title
	}
	if len(titles) < 10 {
		t.Errorf("there are only %d charts, so this test does not mean much", len(titles))
	}
}
