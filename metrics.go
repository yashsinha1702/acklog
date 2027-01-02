package main

// A broker shows how it is doing on a page. It has an address of its own for that
// (the flag -metrics), next to the one for clients. The page is plain text, with one
// number per line:
//
//	# HELP acklog_leads Whether this broker leads.
//	# TYPE acklog_leads gauge
//	acklog_leads 1
//	# HELP acklog_group_lag How many messages a consumer group has not read yet.
//	# TYPE acklog_group_lag gauge
//	acklog_group_lag{group="billing",topic="orders",partition="0"} 12
//
// A browser can show that. But mostly it is for Prometheus, and this is its format.
// That is a program that reads the pages of all brokers every few seconds, and keeps
// what it has read. So one can see how a number has changed, draw it, or be told when it
// looks wrong.
//
// # Where the numbers come from
//
// Most of them are not kept anywhere. When somebody asks for the page, the broker looks
// how things stand: who leads, how many messages a topic has, how far a group has got.
// Only what is over at once has to be counted when it happens: how long a request took,
// and what became of the messages of a share group.
//
// # When something is wrong
//
// That is when people look at the page. So it must not hang only because the rest of the
// broker does. If the disk does not answer, the goroutine of the journal waits for it,
// and whoever wants something from that goroutine waits, too. The page never does. It
// takes some locks, but only those that nobody holds while waiting for the disk or for
// another broker. The lock for a round (atWork in journal.go) is not one of them.
//
// # Who knows what
//
// Only the broker that leads knows how the others are doing, and only that one looks after
// the groups. So only its page has these numbers. The other brokers do not say 0. They
// say nothing.

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// ---- the page ----

// ShowMetrics opens the address for the page, like "localhost:9101". The page is there
// until the server is closed.
func (s *Server) ShowMetrics(address string) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	pages := http.NewServeMux()
	pages.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Write(s.metrics())
	})
	server := &http.Server{Handler: pages, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		listener.Close()
		return net.ErrClosed
	}
	s.metricsServer = server
	go server.Serve(listener)
	log.Printf("showing how the broker is doing at http://%s/metrics", listener.Addr())
	return nil
}

// metrics returns the page.
func (s *Server) metrics() []byte {
	p := &page{}
	state := s.storage.journal.state()
	p.addJournal(state)
	p.addFreeSpace(s.storage.dir)
	s.addLinks(p)
	s.addRequests(p)
	s.addTopics(p)
	if state.leads {
		s.addConsumerGroups(p)
		s.addShareGroups(p)
	}
	p.addProgram(s.started)
	return p.text
}

// page is the text, as far as it has been written.
type page struct {
	text []byte
	name string // the number that it is about now
}

// about begins with another number. A gauge goes up and down. A counter only goes up, and
// begins at 0 again when the broker is started. A histogram is explained at timing.
func (p *page) about(name, kind, help string) {
	p.name = name
	p.text = fmt.Appendf(p.text, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
}

// add writes a line with a value. If there are several of the same kind, labels say which
// one this is: the name of a label, then what it is here, like "topic", "orders".
func (p *page) add(value float64, labels ...string) {
	p.addLine("", value, labels)
}

func (p *page) addLine(ending string, value float64, labels []string) {
	p.text = append(append(p.text, p.name...), ending...)
	between := byte('{')
	for i := 0; i < len(labels); i += 2 {
		what := escapeLabel.Replace(strings.ToValidUTF8(labels[i+1], "?"))
		p.text = append(p.text, between)
		p.text = fmt.Appendf(p.text, `%s="%s"`, labels[i], what)
		between = ','
	}
	if len(labels) > 0 {
		p.text = append(p.text, '}')
	}
	p.text = append(p.text, ' ')
	p.text = strconv.AppendFloat(p.text, value, 'f', -1, 64)
	p.text = append(p.text, '\n')
}

// A client can give a group any name. This one must not look like the end of a label.
var escapeLabel = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// oneOrZero is how the page says yes or no.
func oneOrZero(yes bool) float64 {
	if yes {
		return 1
	}
	return 0
}

// ---- how long things take ----

// timing counts how long something takes: how often it was over after a tenth of a
// millisecond, how often after a quarter of one, and so on. Prometheus calls that a
// histogram. It can tell from this, for example, how long 99 of 100 requests took at
// most.
type timing struct {
	counts [len(timeLimits) + 1]atomic.Int64 // the last one is for everything that took longer
	sum    atomic.Int64                      // of all the times, in nanoseconds
}

var timeLimits = [...]time.Duration{
	100 * time.Microsecond, 250 * time.Microsecond, 500 * time.Microsecond,
	1 * time.Millisecond, 2500 * time.Microsecond, 5 * time.Millisecond,
	10 * time.Millisecond, 25 * time.Millisecond, 50 * time.Millisecond,
	100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond,
	1 * time.Second, 2500 * time.Millisecond, 5 * time.Second,
}

// note takes in one more time.
func (t *timing) note(took time.Duration) {
	i := 0
	for i < len(timeLimits) && took > timeLimits[i] {
		i++
	}
	t.counts[i].Add(1)
	t.sum.Add(int64(took))
}

// addTiming writes a histogram. In the format, every line also counts what the lines
// before it have counted: "le" stands for "less than or equal to".
func (p *page) addTiming(t *timing, labels ...string) {
	count := int64(0)
	for i := range t.counts {
		limit := "+Inf"
		if i < len(timeLimits) {
			limit = strconv.FormatFloat(timeLimits[i].Seconds(), 'f', -1, 64)
		}
		count += t.counts[i].Load()
		p.addLine("_bucket", float64(count), append(slices.Clone(labels), "le", limit))
	}
	p.addLine("_sum", time.Duration(t.sum.Load()).Seconds(), labels)
	p.addLine("_count", float64(count), labels)
}

// ---- the journal, the disk and the other brokers ----

func (p *page) addJournal(state journalState) {
	p.about("acklog_leads", "gauge", "Whether this broker leads.")
	p.add(oneOrZero(state.leads))
	p.about("acklog_leader", "gauge", "The ID of the broker that leads, as far as this one knows. -1 means that it does not know of any.")
	p.add(float64(state.leader))
	p.about("acklog_term", "gauge", "The number of the term. It goes up with every election.")
	p.add(float64(state.term))
	p.about("acklog_votes", "gauge", "Whether this broker may vote. With a new disk it may not, until it has a copy of everything.")
	p.add(oneOrZero(state.votes))
	p.about("acklog_changes_total", "counter", "The number of the last change in the journal that this broker has carried out. All brokers number them in the same way.")
	p.add(float64(state.carriedOut))

	if state.leads && len(state.others) > 0 {
		p.about("acklog_follower_up", "gauge", "Whether another broker is running, as far as the leader knows.")
		for _, b := range state.others {
			p.add(oneOrZero(b.isUp), "broker", fmt.Sprint(b.id))
		}
		p.about("acklog_follower_in_sync", "gauge", "Whether another broker keeps up with the leader.")
		for _, b := range state.others {
			p.add(oneOrZero(b.isInSync), "broker", fmt.Sprint(b.id))
		}
		p.about("acklog_follower_behind_changes", "gauge", "How many changes another broker does not have yet. This is missing if it has not said anything since the leader began to lead.")
		for _, b := range state.others {
			if b.hasAnswered {
				p.add(float64(b.behind), "broker", fmt.Sprint(b.id))
			}
		}
	}

	p.about("acklog_disk_sync_seconds", "histogram", "How long the disk took to confirm what was written to the journal.")
	p.addTiming(state.syncTimes)
	p.about("acklog_disk_waiting_seconds", "gauge", "For how long the broker has been waiting for its disk right now. If this grows, the disk hangs.")
	p.add(state.busyFor.Seconds())
	p.about("acklog_journal_bytes", "gauge", "How long the file of the journal is. With every checkpoint there is a new one.")
	p.add(float64(state.fileLength))
	p.about("acklog_broken", "gauge", "Whether the broker cannot store anything any more until it is started again. The log says why.")
	p.add(oneOrZero(state.isBroken))
}

// addFreeSpace says how much more fits on the disk. If the broker cannot find out, it says
// nothing about that.
func (p *page) addFreeSpace(dir string) {
	if bytes, known := freeSpace(dir); known {
		p.about("acklog_disk_free_bytes", "gauge", "How much more fits on the disk. When it is full, the broker cannot store anything any more.")
		p.add(bytes)
	}
}

// addLinks says which of the other brokers can be reached. Unlike the leader's numbers about them
// this is on every page, so it also shows when two followers cannot reach each other.
func (s *Server) addLinks(p *page) {
	if len(s.cluster.links) == 0 {
		return
	}
	p.about("acklog_reaches", "gauge", "Whether this broker reaches another one, that is whether it has got an answer from there within the last second.")
	for _, l := range s.cluster.links {
		p.add(oneOrZero(l.reaches()), "broker", fmt.Sprint(l.hello.to))
	}
}

// ---- the requests ----

// requestNames is what Kafka calls the requests.
var requestNames = map[int16]string{
	apiKeyProduce:             "Produce",
	apiKeyFetch:               "Fetch",
	apiKeyListOffsets:         "ListOffsets",
	apiKeyMetadata:            "Metadata",
	apiKeyOffsetCommit:        "OffsetCommit",
	apiKeyOffsetFetch:         "OffsetFetch",
	apiKeyFindCoordinator:     "FindCoordinator",
	apiKeyJoinGroup:           "JoinGroup",
	apiKeyHeartbeat:           "Heartbeat",
	apiKeyLeaveGroup:          "LeaveGroup",
	apiKeySyncGroup:           "SyncGroup",
	apiKeyApiVersions:         "ApiVersions",
	apiKeyCreateTopics:        "CreateTopics",
	apiKeyInitProducerId:      "InitProducerId",
	apiKeyShareGroupHeartbeat: "ShareGroupHeartbeat",
	apiKeyShareFetch:          "ShareFetch",
	apiKeyShareAcknowledge:    "ShareAcknowledge",
}

// requestTimes has a timing for every kind of request. The map itself never changes, so
// nobody needs a lock for it.
type requestTimes map[int16]*timing

func newRequestTimes() requestTimes {
	times := make(requestTimes)
	for apiKey := range requestNames {
		times[apiKey] = new(timing)
	}
	return times
}

// noteRequest notes how long it took to answer a request. err says why there is no answer.
func (s *Server) noteRequest(request []byte, took time.Duration, err error) {
	if err == errNoLeader {
		s.sentAway.Add(1)
	}
	if err != nil {
		return
	}
	// A request begins with its kind, and there was an answer, so it is one that we know.
	s.requestTimes[int16(binary.BigEndian.Uint16(request))].note(took)
}

func (s *Server) addRequests(p *page) {
	p.about("acklog_request_seconds", "histogram", "How long it took to answer a request. Fetch, ShareFetch, JoinGroup and SyncGroup also wait on purpose, for new messages or for other consumers.")
	for _, api := range supportedAPIs {
		if t := s.requestTimes[api.apiKey]; t.sum.Load() > 0 { // or the page would be long
			p.addTiming(t, "request", requestNames[api.apiKey])
		}
	}
	p.about("acklog_requests_without_leader_total", "counter", "How many requests got no answer because this broker did not know who leads.")
	p.add(float64(s.sentAway.Load()))
	p.about("acklog_connections", "gauge", "How many connections are open, from clients and from other brokers.")
	p.add(float64(s.connectionCount()))
}

func (s *Server) connectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.connections)
}

// ---- the topics ----

func (s *Server) addTopics(p *page) {
	topics := s.topics.all()
	p.about("acklog_topic_messages_total", "counter", "How many messages a partition has got so far, on this broker.")
	for _, t := range topics {
		for i, l := range t.partitions {
			p.add(float64(l.end()), "topic", t.name, "partition", fmt.Sprint(i))
		}
	}
	p.about("acklog_topic_bytes", "gauge", "How long the file of a partition is, on this broker.")
	for _, t := range topics {
		for i, l := range t.partitions {
			p.add(float64(l.length()), "topic", t.name, "partition", fmt.Sprint(i))
		}
	}
}

// ---- the consumer groups ----

func (s *Server) addConsumerGroups(p *page) {
	groups := s.groups.numbers()
	p.about("acklog_group_members", "gauge", "How many members a consumer group has.")
	for _, g := range groups {
		p.add(float64(g.members), "group", g.name)
	}
	p.about("acklog_group_generation", "gauge", "The generation of a consumer group. It goes up whenever the partitions are shared out anew.")
	for _, g := range groups {
		p.add(float64(g.generation), "group", g.name)
	}
	p.about("acklog_group_lag", "gauge", "How many messages of a partition a consumer group has not read yet, going by the offsets that it has committed.")
	for _, group := range s.offsets.groupNames() {
		for _, c := range s.offsets.all(group) {
			if t, found := s.topics.get(c.topic); found && int(c.partition) < len(t.partitions) {
				lag := max(0, t.partitions[c.partition].end()-c.offset)
				p.add(float64(lag), "group", group, "topic", c.topic, "partition", fmt.Sprint(c.partition))
			}
		}
	}
}

// groupNumbers is what the page says about a group.
type groupNumbers struct {
	name       string
	members    int
	generation int32
}

// numbers returns the consumer groups, sorted by name.
func (s *groupStore) numbers() (list []groupNumbers) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.groups {
		list = append(list, groupNumbers{g.name, len(g.members), g.generation})
	}
	slices.SortFunc(list, func(a, b groupNumbers) int { return cmp.Compare(a.name, b.name) })
	return list
}

// shareNumbers does the same for the share groups. They have no generation.
func (s *groupStore) shareNumbers() (list []groupNumbers) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, g := range s.shareGroups {
		list = append(list, groupNumbers{name: name, members: len(g.members)})
	}
	slices.SortFunc(list, func(a, b groupNumbers) int { return cmp.Compare(a.name, b.name) })
	return list
}

// groupNames returns every group that has committed offsets, sorted by name.
func (s *offsetStore) groupNames() (names []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.groups {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// ---- the share groups ----

// deliveryCounts counts what happens to the messages of a shared partition, from the moment
// when this broker begins to lead. Every message that is handed out has one result in the
// end. So the deliveries are all results together, and the messages that are out right now.
type deliveryCounts struct {
	deliveries int64
	results    [len(resultNames)]int64
	givenUp    int64 // how many messages came back so often that nobody gets them any more
}

// The results. The first four are what a consumer can say about a message, with Kafka's
// numbers (see acknowledge). The others are for when it says nothing.
const (
	resultTimeUp       int8 = 4
	resultConsumerGone int8 = 5
)

var resultNames = [...]string{
	ackGap:             "gap",
	ackAccept:          "accepted",
	ackRelease:         "released",
	ackReject:          "rejected",
	resultTimeUp:       "time_up",
	resultConsumerGone: "consumer_gone",
}

// shareNumbers is what the page says about a partition of a share group.
type shareNumbers struct {
	labels        []string
	lag, inFlight int64
	deliveryCounts
}

// numbers returns what there is to say about every partition of every share group.
//
// The members of a share group take messages from all partitions of their topics. So if a
// group has begun with one of them, the others are its work, too. The store does not know
// of a partition as long as nobody has asked for its messages since this broker leads.
func (st *shareStore) numbers(topics *topicStore) (list []shareNumbers) {
	st.mu.Lock()
	defer st.mu.Unlock()
	seen := make(map[sharedPartitionKey]bool) // partition 0 stands for the whole topic here
	for key := range st.partitions {
		key.index = 0
		t, found := topics.getByID(key.topic)
		if !found || seen[key] {
			continue
		}
		seen[key] = true
		for i := range t.partitions {
			key.index = int32(i)
			list = append(list, st.numbersOf(key, t))
		}
	}
	slices.SortFunc(list, func(a, b shareNumbers) int { return slices.Compare(a.labels, b.labels) })
	return list
}

// numbersOf returns what there is to say about one of them.
func (st *shareStore) numbersOf(key sharedPartitionKey, t *topic) shareNumbers {
	p := st.partitions[key]
	if p == nil {
		p = &sharedPartition{} // nobody has had a message from it yet
	}
	n := shareNumbers{deliveryCounts: p.counts}
	n.labels = []string{"group", key.group, "topic", t.name, "partition", fmt.Sprint(key.index)}
	n.lag = t.partitions[key.index].end() - p.start
	now := st.now()
	for _, m := range p.messages {
		switch {
		case m.state == messageDone:
			n.lag--
		case m.state == messageLocked && now.Before(m.lockedUntil):
			n.inFlight++
		case m.state == messageLocked:
			n.results[resultTimeUp]++ // nobody has looked at it since then, see unlockExpired
		}
	}
	return n
}

func (s *Server) addShareGroups(p *page) {
	p.about("acklog_share_members", "gauge", "How many members a share group has.")
	for _, g := range s.groups.shareNumbers() {
		p.add(float64(g.members), "group", g.name)
	}

	list := s.shares.numbers(s.topics)
	p.about("acklog_share_lag", "gauge", "How many messages of a partition a share group has not finished yet.")
	for _, n := range list {
		p.add(float64(n.lag), n.labels...)
	}
	p.about("acklog_share_in_flight", "gauge", "How many of these a consumer has right now.")
	for _, n := range list {
		p.add(float64(n.inFlight), n.labels...)
	}
	p.about("acklog_share_deliveries_total", "counter", "How many times a message was handed out to a share group.")
	for _, n := range list {
		p.add(float64(n.deliveries), n.labels...)
	}
	p.about("acklog_share_results_total", "counter", "What became of the messages that were handed out. After accepted, rejected and gap a message is done. After the others it is handed out again.")
	for _, n := range list {
		for i, name := range resultNames {
			p.add(float64(n.results[i]), append(slices.Clone(n.labels), "result", name)...)
		}
	}
	p.about("acklog_share_given_up_total", "counter", "How many messages were handed out five times and never finished. Nobody gets them any more.")
	for _, n := range list {
		p.add(float64(n.givenUp), n.labels...)
	}
}

// ---- the program ----

// addProgram writes a few numbers about the program. Other programs in Go have the same
// ones, under the same names.
func (p *page) addProgram(started time.Time) {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	p.about("process_start_time_seconds", "gauge", "When the broker was started, in seconds since 1970.")
	p.add(float64(started.UnixMilli()) / 1000)
	p.about("go_goroutines", "gauge", "How many goroutines there are.")
	p.add(float64(runtime.NumGoroutine()))
	p.about("go_memstats_alloc_bytes", "gauge", "How much memory is in use.")
	p.add(float64(memory.Alloc))
}
