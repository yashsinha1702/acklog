package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// maxRequestSize is the largest request we accept, in bytes. Every request
// starts by announcing its own size, so without a limit a broken client could
// make us reserve gigabytes of memory by sending four bytes.
const maxRequestSize = 16 * 1024 * 1024

// Server is the broker's front door. It accepts TCP connections and answers
// the requests that arrive on them.
type Server struct {
	listener net.Listener

	// The addresses we give to clients, in the order of the brokers' IDs. A
	// client connects to any broker it knows, asks it for the list of brokers,
	// and from then on uses the addresses in that list.
	addresses []brokerAddress

	// What is stored on the disk, and five short names for what is in it.
	storage     *storage
	topics      *topicStore
	offsets     *offsetStore
	shares      *shareStore
	groups      *groupStore
	producerIDs *producerIDs

	cluster *cluster // the brokers that keep the same journal

	// A consumer that has read everything waits for more. Producers announce
	// new messages here, and the waiting consumers look again.
	newMessages *signal

	// The longest a consumer may be kept waiting for new messages, whatever
	// it asks for.
	maxFetchWait time.Duration

	// The longest a client is kept waiting for a leader, see leader.go.
	maxLeaderWait time.Duration

	// To stop cleanly, Close has to shut the open connections and wait for
	// the goroutines that are serving them. So the server keeps track of both.
	mu          sync.Mutex
	connections map[net.Conn]bool
	closed      bool
	closing     chan struct{}  // closed when Close is called, to end any waiting
	serving     sync.WaitGroup // counts the goroutines serving a connection

	// Every connection gets a number, which is one more than the number of
	// the connection before it.
	lastConnection atomic.Uint64

	// What is counted for the page with the numbers (metrics.go), and the server
	// that shows it, if there is one.
	started       time.Time
	requestTimes  requestTimes
	sentAway      atomic.Int64 // how many requests got no answer because nobody leads
	metricsServer *http.Server
}

// newServer makes a server around what is stored on the disk. It is not
// listening yet.
func newServer(st *storage, all *cluster) *Server {
	for _, l := range all.links {
		l.receive = st.journal.receive
	}
	closing := make(chan struct{})
	st.groups.closing = closing
	return &Server{
		addresses:     all.addresses,
		storage:       st,
		topics:        st.topics,
		offsets:       st.offsets,
		shares:        st.shares,
		producerIDs:   st.producerIDs,
		groups:        st.groups,
		cluster:       all,
		newMessages:   newSignal(),
		maxFetchWait:  time.Minute,
		maxLeaderWait: leaderTicks * all.tickTime,
		connections:   make(map[net.Conn]bool),
		closing:       closing,
		started:       time.Now(),
		requestTimes:  newRequestTimes(),
	}
}

// Listen opens the data folder and a TCP port. The address "127.0.0.1:0" asks
// the operating system for any free port, which is what the tests use.
//
// With syncWrites the broker waits for the disk to confirm every change before
// it tells a client that the change is made.
//
// groupDelay is how long a new consumer group waits for more consumers to join
// before it shares out the partitions for the first time.
//
// all is the list of brokers that keep the same data, and which one this is.
func Listen(address, dataDir string, syncWrites bool, groupDelay time.Duration, all *cluster) (*Server, error) {
	// The port comes first. If this broker is running already, this fails, and
	// it has not touched the files of the one that is running.
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	st, err := openStorage(dataDir, syncWrites, all)
	if err != nil {
		listener.Close()
		return nil, fmt.Errorf("opening the data folder: %w", err)
	}

	server := newServer(st, all)
	server.listener = listener
	server.groups.firstRebalanceDelay = groupDelay
	if len(server.addresses) == 0 {
		// There is no list of brokers, so it is the address that we listen on.
		listeningOn := listener.Addr().(*net.TCPAddr)
		host := listeningOn.IP.String()
		if listeningOn.IP.IsUnspecified() {
			// We are listening on every network interface (an address like
			// "0.0.0.0"), and that is not something a client can connect to.
			host = "localhost"
		}
		server.addresses = []brokerAddress{{host: host, port: int32(listeningOn.Port)}}
	}

	// One more goroutine watches the clock for the consumer groups. Close
	// waits for it like it waits for the connections.
	server.serving.Add(1)
	go func() {
		defer server.serving.Done()
		server.groups.run()
	}()
	if len(all.others()) > 0 {
		go server.catchUp()
		go server.watchDisk()
	}
	all.start()
	return server, nil
}

// Addr returns the address the server is listening on, like "127.0.0.1:9092".
func (s *Server) Addr() string {
	return s.listener.Addr().String()
}

// Advertise sets the addresses that clients are told to use, one for every
// broker, like "broker.example.com:9092". It is needed when clients cannot reach
// the brokers at the addresses they listen on, for example because the brokers
// run in containers or because the clients have to go through a proxy.
//
// Call it before Serve.
func (s *Server) Advertise(list []string) error {
	if len(list) != int(s.cluster.size()) {
		return fmt.Errorf("the number of brokers is %d, and the number of addresses is %d", s.cluster.size(), len(list))
	}
	var addresses []brokerAddress
	for _, text := range list {
		address, err := parseAddress(text)
		if err != nil {
			return err
		}
		addresses = append(addresses, address)
	}
	s.addresses = addresses
	return nil
}

// Close stops the server. It takes no new connections, shuts the open ones,
// waits until no request is being handled any more, and then closes the files.
func (s *Server) Close() error {
	s.mu.Lock()
	if !s.closed {
		close(s.closing)
	}
	s.closed = true
	err := s.listener.Close()
	for conn := range s.connections {
		conn.Close() // the goroutine serving it notices and stops
	}
	if s.metricsServer != nil {
		s.metricsServer.Close()
	}
	s.mu.Unlock()

	s.serving.Wait()
	s.storage.close()
	s.cluster.close()
	return err
}

// Serve accepts connections until Close is called. Each connection runs in
// its own goroutine, so one slow client cannot hold up the others.
//
// If the server had to stop because its disk failed, the error says so.
func (s *Server) Serve() error {
	for {
		conn, err := s.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return s.storage.journal.failure() // Close was called
		}
		if err != nil {
			return err
		}

		if !s.track(conn) {
			conn.Close() // the server is closing
			continue
		}
		go func() {
			defer s.serving.Done()
			defer s.forget(conn)
			s.handleConnection(conn)
		}()
	}
}

// track remembers an open connection and counts the goroutine that is about
// to serve it. It returns false if the server is closing.
func (s *Server) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false
	}
	s.connections[conn] = true
	s.serving.Add(1)
	return true
}

func (s *Server) forget(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.connections, conn)
}

// handleConnection talks to one client until it disconnects.
//
// The conversation is a loop: read one request, write one response. A Kafka
// client may send several requests without waiting for answers, but it expects
// the answers in the same order. Handling one request at a time gives us that
// order for free.
func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	// Share sessions end with the connection they were opened on (see
	// share_sessions.go). So the connection gets a number to know it by, and
	// the share store is told when it is over.
	connection := connectionID(s.lastConnection.Add(1))
	defer s.shares.connectionClosed(connection)

	for {
		request, err := readFrame(conn)
		if err == io.EOF || errors.Is(err, net.ErrClosed) {
			return // the client closed the connection, or the server is closing
		}
		if err != nil {
			log.Printf("%s: reading request: %v", conn.RemoteAddr(), err)
			return
		}
		if isHello(request) || isCopyRequest(request) {
			// It is not a client, but another broker.
			talk := s.listenTo
			if isCopyRequest(request) {
				talk = s.giveCopy
			}
			if err := talk(conn, &reader{buf: request}); err != nil {
				log.Printf("%s: %v", conn.RemoteAddr(), err)
			}
			return
		}

		began := time.Now()
		response, err := s.handleRequestOn(connection, request)
		s.noteRequest(request, time.Since(began), err)
		if err == errNoLeader {
			return // the client is going to try another broker, see leader.go
		}
		if err != nil {
			// We could not make sense of the request. Like Kafka itself, we
			// close the connection instead of guessing.
			log.Printf("%s: %v", conn.RemoteAddr(), err)
			return
		}

		if response == nil {
			continue // the client asked for no answer
		}

		if err := writeFrame(conn, response); err != nil {
			// The client has gone away without waiting for its answer. That
			// is normal: a consumer that shuts down often has a request
			// waiting here for new messages.
			return
		}
	}
}

// listenTo takes in what another broker has to say, until the connection ends.
// It has begun with a hello.
func (s *Server) listenTo(conn net.Conn, request *reader) error {
	h, err := readHello(request)
	if err != nil {
		return err
	}
	if err := s.cluster.welcome(h); err != nil {
		return err
	}
	tick := s.cluster.tickTime
	var confirmed time.Time
	confirm := func(what byte) {
		conn.Write([]byte{what}) // see link; if this fails, so does the next read
		confirmed = time.Now()
	}
	for {
		size, err := readFrameSize(conn, maxBrokerFrameSize)
		if err != nil {
			return nil // the link to that broker is going to say if it is gone
		}
		frame, began := make([]byte, size), time.Now()
		for has := 0; has < len(frame); {
			n, err := conn.Read(frame[has:])
			if err != nil {
				return nil
			}
			has += n
			if has < len(frame) && time.Since(confirmed) > tick && time.Since(began) < longTicks*tick {
				// It is a long message and a thin network, or it is about to be.
				s.storage.journal.receive(message{from: h.from, to: h.to, body: partOfMessage{}})
				confirm(partArrived)
			}
		}
		m, err := readMessage(frame)
		if err != nil {
			return err
		}
		m.from, m.to = h.from, h.to
		if m.body != (areYouThere{}) {
			s.storage.journal.receive(m)
		}
		if time.Since(confirmed) > tick {
			confirm(arrived)
		}
	}
}

// readFrame reads one message from the connection. On the wire, every Kafka
// message is a 4-byte size followed by that many bytes.
func readFrame(conn io.Reader) ([]byte, error) {
	return readFrameUpTo(conn, maxRequestSize)
}

func readFrameUpTo(conn io.Reader, limit int32) ([]byte, error) {
	size, err := readFrameSize(conn, limit)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func readFrameSize(conn io.Reader, limit int32) (int32, error) {
	var sizeBytes [4]byte
	if _, err := io.ReadFull(conn, sizeBytes[:]); err != nil {
		return 0, err
	}
	size := int32(binary.BigEndian.Uint32(sizeBytes[:]))
	if size < 0 || size > limit {
		return 0, fmt.Errorf("request claims a size of %d bytes", size)
	}
	return size, nil
}

// writeFrame sends one message: its size, then its bytes.
func writeFrame(conn io.Writer, payload []byte) error {
	frame := make([]byte, 0, 4+len(payload))
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(payload)))
	frame = append(frame, payload...)
	_, err := conn.Write(frame)
	return err
}

// requestHeader is how every request begins, whatever it is asking for.
type requestHeader struct {
	apiKey        int16  // which operation the client wants (18 = ApiVersions)
	apiVersion    int16  // which version of that operation's format it used
	correlationID int32  // a number the client chose; we repeat it in the response
	clientID      string // the name the client program gave itself

	// flexible says that the request is in the flexible format (see wire.go).
	// It is not sent: it follows from the operation and its version.
	flexible bool
}

// newResponse starts the response to a request. Every response begins with the
// correlation ID of its request, so that the client can match the answer to
// its question. In the flexible format, tagged fields follow.
func newResponse(header requestHeader) *writer {
	w := &writer{flexible: header.flexible}
	w.int32(header.correlationID)
	w.noTaggedFields()
	return w
}

// handleRequestOn takes the bytes of one request, and the connection it came
// in on, and returns the bytes of its response. The response is nil when the
// client asked for no answer.
func (s *Server) handleRequestOn(connection connectionID, request []byte) ([]byte, error) {
	r := &reader{buf: request}

	var header requestHeader
	header.apiKey = r.int16()
	header.apiVersion = r.int16()
	header.correlationID = r.int32()
	header.clientID = r.string() // in the old format, whatever the version

	// In the flexible format the header ends with tagged fields, and the rest
	// of the request is read the flexible way.
	if isFlexible(header.apiKey, header.apiVersion) {
		header.flexible = true
		r.flexible = true
		r.skipTaggedFields()
	}
	if r.err != nil {
		return nil, fmt.Errorf("reading request header: %w", r.err)
	}

	if header.apiKey == apiKeyApiVersions {
		// ApiVersions must answer even when it does not know the version the
		// client used, so it checks the version itself.
		return handleApiVersions(header, r)
	}

	if !isSupported(header.apiKey, header.apiVersion) {
		return nil, fmt.Errorf("api key %d version %d is not supported", header.apiKey, header.apiVersion)
	}

	if isForAnyBroker(header.apiKey) {
		if answer, err := s.askLeader(request); answer != nil || err != nil {
			return answer, err
		}
	}
	response, err := s.handle(connection, header, r)
	if err == nil && !s.knowsLeader() {
		return nil, errNoLeader // whatever the answer is, it is not from the leader
	}
	return response, err
}

// handle lets the right function do what a request asks for. By now the header
// has been read, and r has the rest.
func (s *Server) handle(connection connectionID, header requestHeader, r *reader) ([]byte, error) {
	switch header.apiKey {
	case apiKeyProduce:
		return s.handleProduce(header, r)
	case apiKeyFetch:
		return s.handleFetch(header, r)
	case apiKeyListOffsets:
		return s.handleListOffsets(header, r)
	case apiKeyMetadata:
		return s.handleMetadata(header, r)
	case apiKeyOffsetCommit:
		return s.handleOffsetCommit(header, r)
	case apiKeyOffsetFetch:
		return s.handleOffsetFetch(header, r)
	case apiKeyFindCoordinator:
		return s.handleFindCoordinator(header, r)
	case apiKeyJoinGroup:
		return s.handleJoinGroup(header, r)
	case apiKeyHeartbeat:
		return s.handleHeartbeat(header, r)
	case apiKeyLeaveGroup:
		return s.handleLeaveGroup(header, r)
	case apiKeySyncGroup:
		return s.handleSyncGroup(header, r)
	case apiKeyCreateTopics:
		return s.handleCreateTopics(header, r)
	case apiKeyInitProducerId:
		return s.handleInitProducerId(header, r)
	case apiKeyShareGroupHeartbeat:
		return s.handleShareGroupHeartbeat(header, r)
	case apiKeyShareFetch:
		return s.handleShareFetch(connection, header, r)
	case apiKeyShareAcknowledge:
		return s.handleShareAcknowledge(header, r)
	default:
		return nil, fmt.Errorf("api key %d is in the supported list but has no handler", header.apiKey)
	}
}
