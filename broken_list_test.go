package main

// This is the list for TestBrokenBrokers: what can be wrong with a broker, what comes of
// it, and which promises to the clients it breaks (they are in report_test.go). I worked out
// the promises by thinking about it, and not from what the test says. For five mistakes the
// report then named a promise that was not in the list, and it was right: I had overlooked
// something. A comment says so there.
//
// Most mistakes are a change to a single line. So the list also says what these lines are
// good for.

// mistake is something that is wrong with a broker.
type mistake struct {
	what   string      // what it does
	harm   string      // what can come of that
	breaks []string    // the promises that it cannot keep then
	lines  []wrongLine // the change to the code
}

// wrongLine is a part of the code, mostly one line, and what is there instead.
type wrongLine struct{ file, right, wrong string }

// anything is what breaks when the brokers do not agree any more about what is stored:
// every promise but those about how soon somebody gets an answer.
var anything = []string{
	"stored", "once", "same for all", "topics", "producer IDs", "up to date", "one at a time",
	"done is done", "nobody forgotten", "too late", "one owner", "stays up", "same copies",
	"it shows", "all is well", "true numbers",
}

var mistakes = []mistake{

	// ---- how the brokers agree ----

	{
		what:   "a change counts as soon as one broker has it",
		harm:   "If that one is gone, so is the change, and a client was told that it is stored.",
		breaks: anything,
		lines:  []wrongLine{{"raft.go", `number := have[len(have)-r.most()]`, `number := have[len(have)-1]`}},
	},
	{
		what:   "a broker votes for one that has less than itself",
		harm:   "Then a broker can lead that does not have everything that counts, and the others throw away what it does not have.",
		breaks: anything,
		lines:  []wrongLine{{"raft.go", `if !goodEnough {`, `if false && !goodEnough {`}},
	},
	{
		what:   "a broker does not write down whom it has voted for",
		harm:   "After a restart it votes a second time, so two brokers can win the same election.",
		breaks: anything,
		lines: []wrongLine{{"raft.go",
			`r.term != r.savedTerm || r.votedFor != r.savedVote || r.newcomer != r.savedNewcomer`,
			`r.newcomer != r.savedNewcomer`}},
	},
	{
		what:   "a broker votes although it has just lost its disk",
		harm:   "It has lost what it had promised to keep. With its vote somebody can win who does not have that either.",
		breaks: anything,
		lines: []wrongLine{{"raft.go",
			"if r.newcomer {\n\t\treturn false // maybe its vote is gone already",
			"if false && r.newcomer {\n\t\treturn false // maybe its vote is gone already"}},
	},
	{
		what:   "a broker with a new disk votes before it has everything again",
		harm:   "It waits until a leader has heard of it, but not until it has got what it had promised to keep.",
		breaks: anything,
		lines: []wrongLine{{"raft.go",
			`if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {`,
			`if r.newcomer && request.newcomer == disk {`}},
	},
	{
		what:   "a broker with a new disk never votes again",
		harm:   "It has everything, but it cannot stand in for another one any more.",
		breaks: []string{"same copies", "without one", "goes on", "it shows", "all is well"},
		lines: []wrongLine{{"raft.go",
			`if r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {`,
			`if false && r.newcomer && request.newcomer == disk && min(r.committed, r.savedEntries) >= request.enough {`}},
	},
	{
		what:   "a leader that nobody follows any more goes on",
		harm:   "Its clients wait for answers that never come, and do not look for the next leader. And its page says that it leads.",
		breaks: []string{"hangs up", "without one", "it shows"},
		lines:  []wrongLine{{"raft.go", `if inTouch < r.most() {`, `if false && inTouch < r.most() {`}},
	},
	{
		what:   "a leader counts the copies of a change from an old term",
		harm:   "Most of the brokers have it, and it can be replaced all the same. That is figure 8 in the paper about Raft, and it takes four elections, each at the wrong moment.",
		breaks: anything,
		lines:  []wrongLine{{"raft.go", `if number > r.committed && r.termOf(number) == r.term {`, `if number > r.committed {`}},
	},
	{
		// At first I had only thought of the first sentence.
		what:   "a leader needs all brokers, and not only most of them",
		harm:   "When one of them is gone, nobody can store anything. When one has lost its disk, it stays like that, because this one does not vote before it has got everything from a leader.",
		breaks: []string{"without one", "goes on", "same copies", "it shows", "all is well"},
		lines:  []wrongLine{{"raft.go", `return brokers/2 + 1`, `return brokers`}},
	},
	{
		what:   "a broker keeps what the next leader does not have",
		harm:   "From then on its journal is different from all others, and nobody knows.",
		breaks: anything,
		lines: []wrongLine{{"raft.go",
			`if e.number <= r.last() && r.termOf(e.number) == e.term {`,
			`if e.number <= r.last() {`}},
	},

	// ---- the journal and the disk ----

	{
		what:   "a broker says that it has something before its disk does",
		harm:   "The leader counts it, then the power goes out, and it is gone.",
		breaks: anything,
		lines: []wrongLine{{"journal.go",
			`for _, m := range j.raft.takeRequests() {`,
			`for _, m := range append(j.raft.takeRequests(), j.raft.takeAnswers()...) {`}},
	},
	{
		what:   "nobody waits until the disk has the journal",
		harm:   "All is well until the power goes out.",
		breaks: anything,
		lines:  []wrongLine{{"journal_files.go", `if !f.syncWrites || !f.unsafe {`, `if true || !f.syncWrites || !f.unsafe {`}},
	},
	{
		what:   "a checkpoint does not wait until the disk has the messages",
		harm:   "It says how long the files with the messages are. After a power cut they are shorter, and the broker cannot start.",
		breaks: []string{"stays up"},
		lines:  []wrongLine{{"log.go", `file, somethingNew := l.file, l.unsafe`, `file, somethingNew := l.file, false`}},
	},
	{
		what:   "a broker that follows leaves out one change in a thousand",
		harm:   "It does not have the same as the others any more, and one day it leads.",
		breaks: anything,
		lines: []wrongLine{{"journal.go",
			`result, err = j.carryOut(e.change)`,
			`if j.raft.role == leading || e.number%1000 != 0 { result, err = j.carryOut(e.change) }`}},
	},
	{
		what:   "nobody notices a disk that hangs",
		harm:   "The other brokers choose a new leader. But the clients of the old one keep waiting for it, and its page says that it leads.",
		breaks: []string{"hangs up", "without one", "it shows"},
		lines:  []wrongLine{{"hanging_disk.go", `if ticks == electionTicks {`, `if ticks == -1 {`}},
	},
	{
		what:   "a broker whose disk hangs does not hang up",
		harm:   "It knows that it cannot answer, and its clients do not.",
		breaks: []string{"hangs up", "without one"},
		lines:  []wrongLine{{"hanging_disk.go", `s.hangUp()`, ``}},
	},
	{
		what:   "a broker that is too far behind gets no copy",
		harm:   "What it needs next has been thrown away everywhere. So it never gets on, and it is as good as gone.",
		breaks: []string{"same copies", "without one", "goes on", "it shows", "all is well"},
		lines:  []wrongLine{{"copy.go", `if !needsCopy {`, `if true || !needsCopy {`}},
	},

	// ---- messages, topics and producers ----

	{
		what:   "nobody looks for messages that come in twice",
		harm:   "A producer that gets no answer sends its message again. Then it is there twice.",
		breaks: []string{"once"},
		lines: []wrongLine{
			{"log.go", `found := l.producers.findRepeat(info); found {`, `found := l.producers.findRepeat(info); false && found {`},
			{"log.go", `if err := l.producers.check(info); err != nil {`, `if err := l.producers.check(info); false && err != nil {`},
		},
	},
	{
		// At first I had only thought of messages that come in twice.
		what:   "a broker forgets at a restart what the producers have sent",
		harm:   "It takes the next message of a producer for one that is out of order, and leaves it out. The others store it, so this broker does not have the same as they do any more.",
		breaks: anything,
		lines: []wrongLine{{"log.go",
			`l.producers.remember(info, l.nextOffset)`,
			`if isNew { l.producers.remember(info, l.nextOffset) }`}},
	},
	{
		what:   "every broker makes up its own ID for a topic",
		harm:   "The next leader has never heard of the IDs that clients and share groups go by.",
		breaks: []string{"topics", "stays up", "goes on"},
		lines:  []wrongLine{{"topics.go", `t := &topic{name: name, id: id}`, `t := &topic{name: name, id: newTopicID()}; _ = id`}},
	},
	{
		what:   "a topic can be created twice",
		harm:   "The second one takes the place of the first, and has none of its messages.",
		breaks: []string{"topics", "true numbers"},
		lines: []wrongLine{
			{"topics.go", "if _, exists := s.get(name); exists {\n\t\terr = errTopicExists", "if _, exists := s.get(name); false && exists {\n\t\terr = errTopicExists"},
			{"topics.go", "if _, exists := s.get(name); exists {\n\t\t// Two clients", "if _, exists := s.get(name); false && exists {\n\t\t// Two clients"},
		},
	},
	{
		what:   "the producer IDs begin anew at a restart",
		harm:   "Two producers get the same ID, and the broker takes the messages of one for repeats of the other.",
		breaks: []string{"producer IDs"},
		lines:  []wrongLine{{"producer_ids.go", `fields.int64(ids.reserved)`, `fields.int64(0)`}},
	},
	{
		what:   "a checkpoint forgets how far the consumer groups have got",
		harm:   "After a restart they begin at the beginning.",
		breaks: []string{"up to date", "true numbers"},
		lines:  []wrongLine{{"checkpoint.go", `st.offsets.writeTo(&fields)`, `(&offsetStore{}).writeTo(&fields)`}},
	},

	// ---- who leads ----

	{
		what:   "a leader does not make sure that it still leads",
		harm:   "An old leader says how things were before the next one began.",
		breaks: []string{"up to date", "one owner"},
		lines:  []wrongLine{{"leader.go", `if !s.leads() || len(s.cluster.links) == 0 {`, `if true {`}},
	},
	{
		what:   "a broker that does not lead asks its journal whether it does",
		harm:   "If its disk hangs, the answer never comes, and somebody is waiting for it.",
		breaks: []string{"hangs up", "without one"},
		lines:  []wrongLine{{"leader.go", `if !s.leads() || len(s.cluster.links) == 0 {`, `if len(s.cluster.links) == 0 {`}},
	},
	{
		what:   "a broker that finds no leader never hangs up",
		harm:   "Its clients wait with it, and do not ask another broker.",
		breaks: []string{"hangs up", "without one"},
		lines: []wrongLine{
			{"leader.go", `timeIsUp := time.After(s.maxLeaderWait)`, `timeIsUp := time.After(time.Hour)`},
			{"leader.go", `if s.storage.journal.hasJustLed(s.maxLeaderWait) {`, `if false && s.storage.journal.hasJustLed(s.maxLeaderWait) {`},
		},
	},

	// ---- share groups ----

	{
		what:   "a consumer gets its messages before that counts",
		harm:   "If the leader is gone then, the next one hands them out as if nobody had them.",
		breaks: []string{"one at a time"},
		lines:  []wrongLine{{"share_fetch.go", `if _, err := piece.change.wait(); err != nil {`, `if err := error(nil); err != nil {`}},
	},
	{
		what:   "a consumer hears that a message is done before that counts",
		harm:   "If the leader is gone then, the next one hands it out again.",
		breaks: []string{"done is done"},
		lines:  []wrongLine{{"share_requests.go", `if p.change == nil {`, `if true || p.change == nil {`}},
	},
	{
		// At first I had not thought of the page, which has said by then that the time was up.
		what:   "a consumer whose time is up still has a say",
		harm:   "The message is not its own any more, and it can finish it all the same.",
		breaks: []string{"too late", "true numbers"},
		lines: []wrongLine{{"share_sessions.go",
			"p.unlockExpired(st.now())\n\terrorCode := p.acknowledge(member, acks)",
			"errorCode := p.acknowledge(member, acks)"}},
	},
	{
		// At first I had not thought of the one who is just getting the message.
		what:   "everybody has a say in every message",
		harm:   "One consumer finishes what another one is still working on, or is just getting.",
		breaks: []string{"too late", "one at a time", "done is done"},
		lines: []wrongLine{{"share_partitions.go",
			`if m.state != messageLocked || m.owner != member {`,
			`if m.state != messageLocked {`}},
	},
	{
		what:   "a message that somebody has goes out to others, too",
		harm:   "The same work is done twice at the same time.",
		breaks: []string{"one at a time", "true numbers"},
		lines: []wrongLine{{"share_partitions.go",
			`return i >= len(p.messages) || p.messages[i].state == messageFree`,
			`return i >= len(p.messages) || p.messages[i].state != messageDone`}},
	},
	{
		what:   "a message can go round for ever",
		harm:   "One that nobody can finish keeps everybody busy.",
		breaks: []string{"nobody forgotten"},
		lines:  []wrongLine{{"share_partitions.go", `if m.deliveries >= maxDeliveries {`, `if false && m.deliveries >= maxDeliveries {`}},
	},
	{
		what:   "the broker gives up on a message after four times, and says five",
		harm:   "The last consumer that could have finished it never gets it.",
		breaks: []string{"nobody forgotten"},
		lines:  []wrongLine{{"share_partitions.go", `if m.deliveries >= maxDeliveries {`, `if m.deliveries >= maxDeliveries-1 {`}},
	},
	{
		what:   "a message that comes back is taken for done",
		harm:   "Nobody has finished it, and nobody gets it any more.",
		breaks: []string{"nobody forgotten"},
		lines: []wrongLine{{"share_partitions.go",
			`*m = sharedMessage{state: messageFree, deliveries: m.deliveries}`,
			`*m = sharedMessage{state: messageDone}`}},
	},
	{
		what:   "the list moves on past messages that somebody still has",
		harm:   "The broker does not know them any more. It does not listen to the consumers that have them.",
		breaks: []string{"one at a time", "nobody forgotten", "true numbers"},
		lines: []wrongLine{{"share_partitions.go",
			`for done < len(p.messages) && p.messages[done].state == messageDone {`,
			`for done < len(p.messages) && p.messages[done].state != messageFree {`}},
	},
	{
		what:   "the journal does not say how often a message was out",
		harm:   "The next leader begins to count from the beginning.",
		breaks: []string{"one at a time", "nobody forgotten"},
		lines:  []wrongLine{{"share_journal.go", `fields.int16(run.deliveries)`, `fields.int16(0)`}},
	},
	{
		what:   "a checkpoint forgets what the share groups have done",
		harm:   "After a restart everything goes out again, also what is done.",
		breaks: []string{"done is done", "one at a time", "nobody forgotten", "true numbers"},
		lines:  []wrongLine{{"checkpoint.go", `st.shares.writeTo(&fields)`, `(&shareStore{}).writeTo(&fields)`}},
	},
	{
		what:   "a copy does not bring what the share groups have done",
		harm:   "If the broker that got the copy leads, everything goes out again.",
		breaks: []string{"done is done", "one at a time", "nobody forgotten", "true numbers"},
		lines: []wrongLine{{"copy.go",
			`st.shares.readFrom(fields)`,
			`(&shareStore{stored: make(map[sharedPartitionKey][]byte)}).readFrom(fields)`}},
	},
	{
		what:   "a broker that leads again goes on with the share groups as they were",
		harm:   "It does not know what has happened while another one led.",
		breaks: []string{"done is done", "one at a time", "nobody forgotten", "true numbers"},
		lines: []wrongLine{{"share_journal.go",
			`st.partitions = partitions`,
			`if len(st.partitions) == 0 { st.partitions = partitions }`}},
	},

	// ---- consumer groups ----

	{
		what:   "the next leader does not know who is in a consumer group",
		harm:   "It gives everything to whoever comes first, and the old members are still working.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups_journal.go", `s.groups = groups`, `s.groups = make(map[string]*group)`}},
	},
	{
		what:   "the next leader begins to count the generations from the beginning",
		harm:   "Then there are two with the same number, and nobody can tell an old member from a new one.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups_journal.go", `g.generation = fields.int32()`, `g.generation = min(1, fields.int32())`}},
	},
	{
		what:   "members get no time when another broker begins to lead",
		harm:   "They are out before they could say a word, and still rely on their partitions.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups_journal.go", `for _, g := range groups {`, `for _, g := range map[string]*group{} {`}},
	},
	{
		what:   "an old leader says that all is as it was",
		harm:   "A member goes on, and the next leader gives its partitions to somebody else. The moment for that is short, because the next one gives every member a full session timeout first.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"heartbeat.go", `if !s.stillLeads() {`, `if !s.leads() {`}},
	},
	{
		what:   "an old leader still tells members which partitions they have",
		harm:   "The next one may give them to others. The moment for that is short, because it gives every member a full session timeout first.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"sync_group.go", `if !s.stillLeads() {`, `if !s.leads() {`}},
	},
	{
		what:   "members get their partitions before that counts",
		harm:   "If the leader is gone then, the next one knows nothing of that, and shares them out differently.",
		breaks: []string{"one owner"},
		lines: []wrongLine{
			{"groups_journal.go", `_, err := change.wait()`, `_, err := change, error(nil)`},
			{"sync_group.go", `if !s.stillLeads() {`, `if !s.leads() {`},
		},
	},
	{
		what:   "the partitions can be shared out twice in one generation",
		harm:   "The second list takes the place of the first one before that counts. If the leader is gone then, the next one goes by the first list, and some members by the second.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups_journal.go", `g.sharedOut = true`, ``}},
	},
	{
		what:   "a member is out after half of its time",
		harm:   "It still relies on its partitions when somebody else gets them.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups.go", `now.After(m.heartbeatDue)`, `now.After(m.heartbeatDue.Add(-m.sessionTimeout/2))`}},
	},
	{
		what:   "a rebalance does not wait for the old members",
		harm:   "Their partitions go to others while they are still working on them.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups.go", "if !m.joining {\n\t\t\treturn", "if false && !m.joining {\n\t\t\treturn"}},
	},
	{
		what:   "a rebalance waits only for a quarter of the time",
		harm:   "A member that is a little slow is out, and still relies on its partitions.",
		breaks: []string{"one owner"},
		lines: []wrongLine{{"groups.go",
			"g.state = groupJoining\n\tg.deadline = s.now().Add(g.rebalanceTimeout())",
			"g.state = groupJoining\n\tg.deadline = s.now().Add(g.rebalanceTimeout() / 4)"}},
	},
	{
		what:   "a member of an old generation is told that all is as it was",
		harm:   "It goes on with partitions that belong to others now.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups.go", `if generation != g.generation {`, `if false && generation != g.generation {`}},
	},
	{
		what:   "a note from an old generation is taken",
		harm:   "It can undo what the next owner of the partition has noted.",
		breaks: []string{"one owner", "up to date"},
		lines:  []wrongLine{{"groups.go", `case generation != g.generation:`, `case false:`}},
	},
	{
		what:   "a note from somebody who is out is taken",
		harm:   "It can undo what the next owner of the partition has noted.",
		breaks: []string{"one owner", "up to date"},
		lines: []wrongLine{{"groups.go",
			"return errorUnknownMemberID\n\tcase generation != g.generation:",
			"return errorNone\n\tcase generation != g.generation:"}},
	},
	{
		what:   "every member gets the partitions of the first one",
		harm:   "All of them do the same work, and the rest is left.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups.go", `return m.assignment, errorNone, nil`, `return g.members[g.leader].assignment, errorNone, nil`}},
	},
	{
		what:   "a checkpoint forgets who is in the consumer groups",
		harm:   "After a restart the broker knows nobody, and gives everything to whoever comes first.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"checkpoint.go", `st.groups.writeTo(&fields)`, `(&groupStore{}).writeTo(&fields)`}},
	},
	{
		what:   "a copy does not say who is in the consumer groups",
		harm:   "If the broker that got the copy leads, it knows nobody.",
		breaks: []string{"one owner"},
		lines: []wrongLine{{"copy.go",
			`st.groups.readFrom(fields)`,
			`(&groupStore{stored: make(map[string][]byte)}).readFrom(fields)`}},
	},
	{
		what:   "a broker that leads again goes on with the members that it knew",
		harm:   "Another one has led, and has shared out the partitions anew.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups_journal.go", `s.groups = groups`, `if len(s.groups) == 0 { s.groups = groups }`}},
	},
	{
		// At first I thought that this breaks no promise at all.
		what:   "a member that fetches its partitions is not taken for alive",
		harm:   "If it comes late to fetch them, its time is up soon after that. Then somebody else gets them, and it still relies on them.",
		breaks: []string{"one owner"},
		lines:  []wrongLine{{"groups.go", `m.heartbeatDue = s.now().Add(m.sessionTimeout) // this shows that the member is alive, like a heartbeat`, ``}},
	},

	// ---- the page with the numbers ----

	{
		what:   "the page waits until the journal has done its work",
		harm:   "If the disk hangs, the page does not come. That is when somebody needs it.",
		breaks: []string{"the page", "it shows"},
		lines: []wrongLine{{"metrics.go",
			`state := s.storage.journal.state()`,
			`s.storage.journal.atWork.Lock(); state := s.storage.journal.state(); s.storage.journal.atWork.Unlock()`}},
	},
	{
		what:   "a broker whose disk hangs ends its page, too",
		harm:   "It hangs up on everybody, also on those who want to know what is wrong.",
		breaks: []string{"the page", "it shows", "all is well"},
		lines:  []wrongLine{{"hanging_disk.go", `s.hangUp()`, `s.hangUp(); s.metricsServer.Close()`}},
	},
	{
		what:   "the page does not say that the disk hangs",
		harm:   "There is a number for that, and it is always 0.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal.go", `busyFor = max(busyFor, time.Since(since))`, `busyFor = 0`}},
	},
	{
		// The broker had this one for a day, and the test has found it.
		what:   "the page does not say that the disk hangs if only a copy waits for it",
		harm:   "The broker still answers the others, but it never catches up. And nobody can see why.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal.go", `range []time.Time{j.busySince, j.copySince} {`, `range []time.Time{j.busySince} {`}},
	},
	{
		what:   "the page does not say that the disk is slow",
		harm:   "The clock is only started when the disk has answered.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal_files.go", `f.syncTimes.note(time.Since(began))`, `began = time.Now(); f.syncTimes.note(time.Since(began))`}},
	},
	{
		what:   "the page does not say that a broker may not vote",
		harm:   "All looks well. So somebody stops another broker, and then nobody can store anything any more.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal.go", `!j.newcomer,`, `true,`}},
	},
	{
		// The broker had this one, too.
		what:   "the page is wrong until the journal has done something",
		harm:   "A broker that was just started with a new disk says that it may vote. If the disk hangs, it says so for a while.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal.go", "j.setLeader(nobody, j.raft.term)\n\tj.noteProgress()", "j.setLeader(nobody, j.raft.term)"}},
	},
	{
		what:   "the leader says that a broker is up when it has heard from it once",
		harm:   "That can be long ago, and the broker is gone.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"journal.go", `isUp:        p.isUp(),`, `isUp:        p.heard,`}},
	},
	{
		what:   "a broker that was too far behind is behind for ever",
		harm:   "It has got everything, and the leader's page does not say so. When an alarm rings for nothing, nobody believes it the next time.",
		breaks: []string{"all is well", "it shows"},
		lines: []wrongLine{{"journal.go",
			`lost := j.raft.role == leading && p.lost`,
			`lost := j.raft.role == leading && (p.lost || j.knownLost[p.id])`}},
	},
	{
		what:   "a broker says that it reaches another one when it has once done so",
		harm:   "Two followers cannot reach each other, and nobody knows until the leader is gone, too.",
		breaks: []string{"it shows"},
		lines:  []wrongLine{{"cluster.go", `time.Since(time.Unix(0, l.answered.Load())) < electionTicks*l.tickTime`, `l.answered.Load() != 0`}},
	},
	{
		what:   "a broker does not ask the others whether they are there",
		harm:   "Two followers have nothing to say to each other. So it looks as if they could not reach each other.",
		breaks: []string{"all is well", "it shows"},
		lines:  []wrongLine{{"cluster.go", `l.deliver(ctx, message{from: l.hello.from, to: l.hello.to, body: areYouThere{}})`, ``}},
	},
	{
		// And this one, for some days.
		what:   "a broker whose disk hangs believes an old leader",
		harm:   "Its page says that this one leads in the new term. That only happens if the old leader has stood still for a while, and wakes up at the wrong moment.",
		breaks: []string{"true numbers"},
		lines: []wrongLine{{"journal.go",
			"isLeader && m.term >= j.term {\n\t\tj.changeLeader(m.from, m.term)",
			"isLeader {\n\t\tj.changeLeader(m.from, j.term)"}},
	},
	{
		what:   "every broker says how the groups are doing",
		harm:   "Only the leader knows that. The others say how things were when they led.",
		breaks: []string{"true numbers"},
		lines:  []wrongLine{{"metrics.go", `if state.leads {`, `if true {`}},
	},
	{
		what:   "a leader counts what others have done before it",
		harm:   "It knows how many messages were done, and not how often they were handed out. So its numbers do not fit together.",
		breaks: []string{"true numbers"},
		lines:  []wrongLine{{"share_journal.go", `p.counts = deliveryCounts{givenUp: p.counts.givenUp}`, ``}},
	},
	{
		what:   "nobody counts the messages whose time was up",
		harm:   "They go out again and again, and nobody can see why.",
		breaks: []string{"true numbers"},
		lines:  []wrongLine{{"share_partitions.go", `p.counts.results[resultTimeUp]++`, ``}},
	},
	{
		what:   "the lag of a share group counts from the beginning",
		harm:   "Everything is done, and it looks as if nobody did anything.",
		breaks: []string{"true numbers"},
		lines:  []wrongLine{{"metrics.go", `n.lag = t.partitions[key.index].end() - p.start`, `n.lag = t.partitions[key.index].end()`}},
	},
	{
		what:   "the lag of a consumer group counts one message too few",
		harm:   "It is 0, and there is still a message that nobody has read.",
		breaks: []string{"true numbers"},
		lines:  []wrongLine{{"metrics.go", `max(0, t.partitions[c.partition].end()-c.offset)`, `max(0, t.partitions[c.partition].end()-c.offset-1)`}},
	},
}
