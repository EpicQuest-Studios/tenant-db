package tck

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type postgresWireFrame struct {
	typ     byte
	payload []byte
	raw     []byte
}

type postgresWireStream struct {
	conn   net.Conn
	reader *bufio.Reader
	write  sync.Mutex
}

func newPostgresWireStream(conn net.Conn) *postgresWireStream {
	return &postgresWireStream{conn: conn, reader: bufio.NewReader(conn)}
}

func (s *postgresWireStream) readStartupBody() ([]byte, error) {
	prefix := make([]byte, 4)
	if _, err := io.ReadFull(s.reader, prefix); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(prefix)
	if length < 8 || length > 16*1024 {
		return nil, fmt.Errorf("invalid PostgreSQL startup packet length %d", length)
	}
	body := make([]byte, int(length)-4)
	_, err := io.ReadFull(s.reader, body)
	return body, err
}

func (s *postgresWireStream) readFrame() (postgresWireFrame, error) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(s.reader, header); err != nil {
		return postgresWireFrame{}, err
	}
	length := binary.BigEndian.Uint32(header[1:5])
	if length < 4 || length > 64*1024*1024 {
		return postgresWireFrame{}, fmt.Errorf("invalid PostgreSQL frame length %d", length)
	}
	payload := make([]byte, int(length)-4)
	if _, err := io.ReadFull(s.reader, payload); err != nil {
		return postgresWireFrame{}, err
	}
	raw := make([]byte, 0, len(header)+len(payload))
	raw = append(raw, header...)
	raw = append(raw, payload...)
	return postgresWireFrame{typ: header[0], payload: payload, raw: raw}, nil
}

func (s *postgresWireStream) writeRaw(raw []byte) error {
	s.write.Lock()
	defer s.write.Unlock()
	for len(raw) != 0 {
		n, err := s.conn.Write(raw)
		if err != nil {
			return err
		}
		raw = raw[n:]
	}
	return nil
}

func postgresWireFrameBytes(typ byte, payload []byte) []byte {
	raw := make([]byte, 5+len(payload))
	raw[0] = typ
	binary.BigEndian.PutUint32(raw[1:5], uint32(len(payload)+4))
	copy(raw[5:], payload)
	return raw
}

func postgresWireCString(value string) []byte {
	out := make([]byte, len(value)+1)
	copy(out, value)
	return out
}

func postgresWireReadCString(payload []byte, offset int) (string, int, error) {
	if offset < 0 || offset >= len(payload) {
		return "", 0, fmt.Errorf("PostgreSQL protocol string offset out of range")
	}
	end := offset
	for end < len(payload) && payload[end] != 0 {
		end++
	}
	if end >= len(payload) {
		return "", 0, fmt.Errorf("unterminated PostgreSQL protocol string")
	}
	return string(payload[offset:end]), end + 1, nil
}

func postgresWireStartupParameters(body []byte) (map[string]string, error) {
	values := map[string]string{}
	if len(body) < 4 {
		return values, fmt.Errorf("PostgreSQL startup body is truncated")
	}
	offset := 4
	for offset < len(body) && body[offset] != 0 {
		key, next, err := postgresWireReadCString(body, offset)
		if err != nil {
			return nil, err
		}
		value, following, err := postgresWireReadCString(body, next)
		if err != nil {
			return nil, err
		}
		values[key] = value
		offset = following
	}
	return values, nil
}

func postgresWireQueryFrame(sql string) []byte {
	return postgresWireFrameBytes('Q', postgresWireCString(sql))
}

type postgresWirePoolerBackend struct {
	stream          *postgresWireStream
	pid             uint32
	secretKey       uint32
	parameterStatus map[string]string
	txStatus        byte
	owner           *postgresWirePoolerClient
	lastOwnerID     int
	inflightUnits   int
	destroyed       bool
	resetting       bool
	resetErrored    bool
	resetDone       chan bool
}

type postgresWirePoolerClient struct {
	id      int
	conn    net.Conn
	backend *postgresWirePoolerBackend
	writeMu sync.Mutex
}

func (c *postgresWirePoolerClient) writeRaw(raw []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	for len(raw) != 0 {
		n, err := c.conn.Write(raw)
		if err != nil {
			return err
		}
		raw = raw[n:]
	}
	return nil
}

type postgresWirePoolerMetrics struct {
	BackendConnectionsCreated   int
	TransactionBoundaryReleases int
	MultiplexingAssignments     int
}

type postgresWirePooler struct {
	upstreamURL string
	mode        string
	maxBackends int

	mu               sync.Mutex
	cond             *sync.Cond
	listener         net.Listener
	closed           bool
	backends         map[*postgresWirePoolerBackend]struct{}
	idle             []*postgresWirePoolerBackend
	backendCount     int
	creatingBackends int
	clients          map[*postgresWirePoolerClient]struct{}
	clientSeq        int

	firstParameterStatus        map[string]string
	firstPID                    uint32
	firstSecret                 uint32
	backendConnectionsCreated   int
	transactionBoundaryReleases int
	multiplexingAssignments     int
}

func startPostgresWirePooler(ctx context.Context, upstreamURL, mode string, maxBackends int) (*postgresWirePooler, error) {
	if maxBackends < 1 {
		maxBackends = 1
	}
	pooler := &postgresWirePooler{
		upstreamURL: upstreamURL,
		mode:        mode,
		maxBackends: maxBackends,
		backends:    map[*postgresWirePoolerBackend]struct{}{},
		clients:     map[*postgresWirePoolerClient]struct{}{},
	}
	pooler.cond = sync.NewCond(&pooler.mu)
	first, err := pooler.connectBackend(ctx)
	if err != nil {
		return nil, err
	}
	pooler.mu.Lock()
	pooler.idle = append(pooler.idle, first)
	pooler.firstParameterStatus = first.parameterStatus
	pooler.firstPID = first.pid
	pooler.firstSecret = first.secretKey
	pooler.mu.Unlock()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pooler.destroyBackend(first)
		return nil, err
	}
	pooler.listener = listener
	go pooler.acceptLoop()
	return pooler, nil
}

func (p *postgresWirePooler) clientURL() string {
	parsed, err := url.Parse(p.upstreamURL)
	if err != nil {
		return p.upstreamURL
	}
	parsed.Host = net.JoinHostPort("127.0.0.1", strconv.Itoa(p.listener.Addr().(*net.TCPAddr).Port))
	return parsed.String()
}

func (p *postgresWirePooler) metrics() postgresWirePoolerMetrics {
	p.mu.Lock()
	defer p.mu.Unlock()
	return postgresWirePoolerMetrics{BackendConnectionsCreated: p.backendConnectionsCreated, TransactionBoundaryReleases: p.transactionBoundaryReleases, MultiplexingAssignments: p.multiplexingAssignments}
}

func (p *postgresWirePooler) connectBackend(ctx context.Context) (*postgresWirePoolerBackend, error) {
	config, err := pgconn.ParseConfig(p.upstreamURL)
	if err != nil {
		return nil, err
	}
	config.RuntimeParams["application_name"] = "tenantdb-wire-pooler-" + p.mode
	config.ConnectTimeout = 5 * time.Second
	conn, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err := conn.SyncConn(ctx); err != nil {
		_ = conn.Close(context.Background())
		return nil, err
	}
	hijacked, err := conn.Hijack()
	if err != nil {
		_ = conn.Close(context.Background())
		return nil, err
	}
	status := hijacked.TxStatus
	if status == 0 {
		status = 'I'
	}
	parameters := map[string]string{}
	for key, value := range hijacked.ParameterStatuses {
		parameters[key] = value
	}
	backend := &postgresWirePoolerBackend{
		stream:          newPostgresWireStream(hijacked.Conn),
		pid:             hijacked.PID,
		secretKey:       binary.BigEndian.Uint32(hijacked.SecretKey),
		parameterStatus: parameters,
		txStatus:        status,
	}
	p.mu.Lock()
	p.backends[backend] = struct{}{}
	p.backendCount++
	p.backendConnectionsCreated++
	p.mu.Unlock()
	go p.backendPump(backend)
	return backend, nil
}

func (p *postgresWirePooler) acceptLoop() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		go p.handleClient(conn)
	}
}

func (p *postgresWirePooler) attachLocked(client *postgresWirePoolerClient, backend *postgresWirePoolerBackend) {
	backend.owner = client
	client.backend = backend
	if backend.lastOwnerID != 0 && backend.lastOwnerID != client.id {
		p.multiplexingAssignments++
	}
	backend.lastOwnerID = client.id
}

func (p *postgresWirePooler) acquire(client *postgresWirePoolerClient) (*postgresWirePoolerBackend, error) {
	p.mu.Lock()
	if client.backend != nil && !client.backend.destroyed {
		backend := client.backend
		p.mu.Unlock()
		return backend, nil
	}
	for {
		if p.closed {
			p.mu.Unlock()
			return nil, fmt.Errorf("PostgreSQL wire pooler is closed")
		}
		if len(p.idle) != 0 {
			backend := p.idle[len(p.idle)-1]
			p.idle = p.idle[:len(p.idle)-1]
			if !backend.destroyed {
				p.attachLocked(client, backend)
				p.mu.Unlock()
				return backend, nil
			}
			continue
		}
		if p.backendCount+p.creatingBackends < p.maxBackends {
			p.creatingBackends++
			p.mu.Unlock()
			backend, err := p.connectBackend(context.Background())
			p.mu.Lock()
			p.creatingBackends--
			if err != nil {
				p.cond.Broadcast()
				p.mu.Unlock()
				return nil, err
			}
			if p.closed {
				p.mu.Unlock()
				p.destroyBackend(backend)
				return nil, fmt.Errorf("PostgreSQL wire pooler is closed")
			}
			p.attachLocked(client, backend)
			p.mu.Unlock()
			return backend, nil
		}
		p.cond.Wait()
	}
}

func (p *postgresWirePooler) releaseAtTransactionBoundaryLocked(backend *postgresWirePoolerBackend) {
	if backend.destroyed || p.closed {
		return
	}
	p.transactionBoundaryReleases++
	p.idle = append(p.idle, backend)
	p.cond.Broadcast()
}

func (p *postgresWirePooler) finishResetLocked(backend *postgresWirePoolerBackend, clean bool) {
	if !backend.resetting {
		return
	}
	backend.resetting = false
	done := backend.resetDone
	backend.resetDone = nil
	if done != nil {
		done <- clean
	}
}

func (p *postgresWirePooler) destroyBackend(backend *postgresWirePoolerBackend) {
	p.mu.Lock()
	if _, ok := p.backends[backend]; !ok {
		p.mu.Unlock()
		return
	}
	delete(p.backends, backend)
	if backend.owner != nil {
		backend.owner.backend = nil
		backend.owner = nil
	}
	for i, idle := range p.idle {
		if idle == backend {
			p.idle = append(p.idle[:i], p.idle[i+1:]...)
			break
		}
	}
	p.backendCount--
	backend.destroyed = true
	p.finishResetLocked(backend, false)
	p.cond.Broadcast()
	p.mu.Unlock()
	_ = backend.stream.conn.Close()
}

func (p *postgresWirePooler) backendPump(backend *postgresWirePoolerBackend) {
	for {
		frame, err := backend.stream.readFrame()
		if err != nil {
			p.destroyBackend(backend)
			return
		}
		p.mu.Lock()
		if backend.resetting {
			if frame.typ == 'E' {
				backend.resetErrored = true
			}
			if frame.typ == 'Z' {
				clean := !backend.resetErrored && len(frame.payload) == 1 && frame.payload[0] == 'I'
				backend.resetErrored = false
				p.finishResetLocked(backend, clean)
			}
			p.mu.Unlock()
			continue
		}
		owner := backend.owner
		if frame.typ == 'Z' {
			if len(frame.payload) == 1 {
				backend.txStatus = frame.payload[0]
			}
			if backend.inflightUnits > 0 {
				backend.inflightUnits--
			}
			if owner != nil && p.mode == "transaction" && backend.inflightUnits == 0 && backend.txStatus == 'I' {
				owner.backend = nil
				backend.owner = nil
				p.releaseAtTransactionBoundaryLocked(backend)
			}
		}
		p.mu.Unlock()
		if owner != nil {
			_ = owner.writeRaw(frame.raw)
		}
	}
}

func (p *postgresWirePooler) writeStartup(client *postgresWirePoolerClient, parameters map[string]string) error {
	if err := client.writeRaw(postgresWireFrameBytes('R', []byte{0, 0, 0, 0})); err != nil {
		return err
	}
	p.mu.Lock()
	statuses := map[string]string{}
	for key, value := range p.firstParameterStatus {
		statuses[key] = value
	}
	pid := p.firstPID
	secret := p.firstSecret
	p.mu.Unlock()
	if applicationName, ok := parameters["application_name"]; ok {
		statuses["application_name"] = applicationName
	}
	for name, value := range statuses {
		payload := append(postgresWireCString(name), postgresWireCString(value)...)
		if err := client.writeRaw(postgresWireFrameBytes('S', payload)); err != nil {
			return err
		}
	}
	key := make([]byte, 8)
	binary.BigEndian.PutUint32(key[0:4], pid)
	binary.BigEndian.PutUint32(key[4:8], secret)
	if err := client.writeRaw(postgresWireFrameBytes('K', key)); err != nil {
		return err
	}
	return client.writeRaw(postgresWireFrameBytes('Z', []byte{'I'}))
}

func (p *postgresWirePooler) handleClient(conn net.Conn) {
	_ = conn.(*net.TCPConn).SetNoDelay(true)
	stream := newPostgresWireStream(conn)
	var startup []byte
	for {
		body, err := stream.readStartupBody()
		if err != nil {
			_ = conn.Close()
			return
		}
		if len(body) == 4 {
			code := binary.BigEndian.Uint32(body)
			if code == 80877103 || code == 80877104 {
				_, _ = conn.Write([]byte{'N'})
				continue
			}
		}
		startup = body
		break
	}
	if len(startup) < 4 || binary.BigEndian.Uint32(startup[0:4]) != 196608 {
		_ = conn.Close()
		return
	}
	parameters, err := postgresWireStartupParameters(startup)
	if err != nil {
		_ = conn.Close()
		return
	}
	p.mu.Lock()
	p.clientSeq++
	client := &postgresWirePoolerClient{id: p.clientSeq, conn: conn}
	p.clients[client] = struct{}{}
	p.mu.Unlock()
	if err := p.writeStartup(client, parameters); err != nil {
		p.detachClient(client)
		_ = conn.Close()
		return
	}
	for {
		frame, err := stream.readFrame()
		if err != nil {
			break
		}
		if frame.typ == 'X' {
			break
		}
		if frame.typ == 'p' {
			continue
		}
		backend, err := p.acquire(client)
		if err != nil {
			break
		}
		p.mu.Lock()
		if frame.typ == 'Q' || frame.typ == 'S' || frame.typ == 'F' {
			backend.inflightUnits++
		}
		p.mu.Unlock()
		if err := backend.stream.writeRaw(frame.raw); err != nil {
			break
		}
	}
	p.detachClient(client)
	_ = conn.Close()
}

func (p *postgresWirePooler) detachClient(client *postgresWirePoolerClient) {
	p.mu.Lock()
	delete(p.clients, client)
	backend := client.backend
	client.backend = nil
	if backend != nil && backend.owner == client {
		backend.owner = nil
	}
	cleanSession := backend != nil && p.mode == "session" && !backend.destroyed && backend.txStatus == 'I' && backend.inflightUnits == 0
	p.mu.Unlock()
	if backend == nil {
		return
	}
	if cleanSession {
		p.resetSessionBackend(backend)
		return
	}
	p.destroyBackend(backend)
}

func (p *postgresWirePooler) resetSessionBackend(backend *postgresWirePoolerBackend) {
	p.mu.Lock()
	if backend.destroyed || backend.txStatus != 'I' || backend.inflightUnits != 0 || backend.owner != nil || backend.resetting {
		p.mu.Unlock()
		p.destroyBackend(backend)
		return
	}
	backend.resetting = true
	backend.resetErrored = false
	backend.resetDone = make(chan bool, 1)
	done := backend.resetDone
	p.mu.Unlock()
	if err := backend.stream.writeRaw(postgresWireQueryFrame("DISCARD ALL")); err != nil {
		p.destroyBackend(backend)
		return
	}
	clean := <-done
	p.mu.Lock()
	if clean && !p.closed && !backend.destroyed {
		p.idle = append(p.idle, backend)
		p.cond.Broadcast()
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	p.destroyBackend(backend)
}

func (p *postgresWirePooler) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	listener := p.listener
	clients := make([]*postgresWirePoolerClient, 0, len(p.clients))
	for client := range p.clients {
		clients = append(clients, client)
	}
	backends := make([]*postgresWirePoolerBackend, 0, len(p.backends))
	for backend := range p.backends {
		backends = append(backends, backend)
	}
	p.cond.Broadcast()
	p.mu.Unlock()
	if listener != nil {
		_ = listener.Close()
	}
	for _, client := range clients {
		_ = client.conn.Close()
	}
	for _, backend := range backends {
		p.destroyBackend(backend)
	}
}

func postgresWireTextValue(row []byte) (string, bool) {
	if row == nil {
		return "", true
	}
	return string(row), false
}

func postgresWireBoolValue(row []byte) bool {
	text, null := postgresWireTextValue(row)
	return !null && text == "t"
}

func postgresWireIntValue(row []byte) int {
	text, null := postgresWireTextValue(row)
	if null {
		return 0
	}
	value, _ := strconv.Atoi(text)
	return value
}

func runPostgresWirePoolerTopologyProbe(ctx context.Context, topology, upstreamURL string) (map[string]any, error) {
	endpoint := upstreamURL
	var pooler *postgresWirePooler
	if topology != "direct" {
		started, err := startPostgresWirePooler(ctx, upstreamURL, topology, 2)
		if err != nil {
			return nil, err
		}
		pooler = started
		endpoint = started.clientURL()
	}
	clientA, err := connectPostgresWireProbe(ctx, endpoint)
	if err != nil {
		if pooler != nil {
			pooler.close()
		}
		return nil, err
	}
	clientB, err := connectPostgresWireProbe(ctx, endpoint)
	if err != nil {
		_ = clientA.Close(ctx)
		if pooler != nil {
			pooler.close()
		}
		return nil, err
	}
	defer func() {
		_ = clientA.Close(context.Background())
		_ = clientB.Close(context.Background())
		if pooler != nil {
			pooler.close()
		}
	}()
	query := func(conn *pgconn.PgConn, sql string) (postgresWireProbeRow, error) {
		return queryPostgresWireProbe(ctx, conn, sql)
	}
	initial, err := query(clientA, `SELECT pg_backend_pid() AS pid,set_config('tenantdb.pooler_probe','session-value',false) AS value`)
	if err != nil {
		return nil, err
	}
	if err := execPostgresWireProbe(ctx, clientB, `BEGIN`); err != nil {
		return nil, err
	}
	pinned, err := query(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`)
	if err != nil {
		return nil, err
	}
	reassigned, err := query(clientA, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`)
	if err != nil {
		return nil, err
	}
	if err := execPostgresWireProbe(ctx, clientB, `SET LOCAL tenantdb.pooler_probe = 'local-value'`); err != nil {
		return nil, err
	}
	local, err := query(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value`)
	if err != nil {
		return nil, err
	}
	xactLock, err := query(clientB, `SELECT pg_try_advisory_xact_lock(93173102) AS acquired`)
	if err != nil {
		return nil, err
	}
	if err := execPostgresWireProbe(ctx, clientB, `COMMIT`); err != nil {
		return nil, err
	}
	afterCommit, err := query(clientB, `SELECT pg_backend_pid() AS pid,current_setting('tenantdb.pooler_probe',true) AS value,pg_try_advisory_lock(93173102) AS lock_acquired`)
	if err != nil {
		return nil, err
	}
	if afterCommit.lockAcquired {
		_ = execPostgresWireProbe(ctx, clientB, `SELECT pg_advisory_unlock(93173102) AS unlocked`)
	}
	metrics := postgresWirePoolerMetrics{}
	if pooler != nil {
		metrics = pooler.metrics()
	}
	return map[string]any{
		"wireProtocol":                       true,
		"proxied":                            topology != "direct",
		"backendConnections":                 metrics.BackendConnectionsCreated,
		"transactionBoundaryReleaseObserved": metrics.TransactionBoundaryReleases > 0,
		"multiplexingObserved":               metrics.MultiplexingAssignments > 0,
		"sessionSetPersisted":                reassigned.value == "session-value" && !reassigned.valueIsNull,
		"crossClientSessionStateLeak":        pinned.value == "session-value" && !pinned.valueIsNull,
		"backendPidStable":                   initial.pid != 0 && initial.pid == reassigned.pid,
		"backendReassignmentObserved":        initial.pid != 0 && reassigned.pid != 0 && initial.pid != reassigned.pid,
		"backendMultiplexedAcrossClients":    initial.pid != 0 && initial.pid == pinned.pid,
		"backendReusedAfterCommit":           pinned.pid != 0 && afterCommit.pid == pinned.pid,
		"localSetVisibleInTransaction":       local.value == "local-value" && !local.valueIsNull,
		"localSetReset":                      afterCommit.value != "local-value",
		"xactAdvisoryReleased":               xactLock.acquired && afterCommit.lockAcquired,
		"clientBackendSeparationWhilePinned": pinned.pid != 0 && reassigned.pid != 0 && pinned.pid != reassigned.pid,
	}, nil
}

type postgresWireProbeRow struct {
	pid          int
	value        string
	valueIsNull  bool
	acquired     bool
	lockAcquired bool
}

func connectPostgresWireProbe(ctx context.Context, rawURL string) (*pgconn.PgConn, error) {
	config, err := pgconn.ParseConfig(rawURL)
	if err != nil {
		return nil, err
	}
	config.RuntimeParams["application_name"] = "tenantdb-wire-pooler-probe"
	config.ConnectTimeout = 5 * time.Second
	return pgconn.ConnectConfig(ctx, config)
}

func execPostgresWireProbe(ctx context.Context, conn *pgconn.PgConn, sql string) error {
	results, err := conn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return err
	}
	for _, result := range results {
		if result.Err != nil {
			return result.Err
		}
	}
	return nil
}

func queryPostgresWireProbe(ctx context.Context, conn *pgconn.PgConn, sql string) (postgresWireProbeRow, error) {
	results, err := conn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return postgresWireProbeRow{}, err
	}
	if len(results) == 0 || len(results[0].Rows) == 0 {
		return postgresWireProbeRow{}, fmt.Errorf("probe query returned no rows")
	}
	result := results[0]
	if result.Err != nil {
		return postgresWireProbeRow{}, result.Err
	}
	row := result.Rows[0]
	out := postgresWireProbeRow{}
	if len(row) > 0 {
		out.pid = postgresWireIntValue(row[0])
	}
	if len(row) > 1 {
		out.value, out.valueIsNull = postgresWireTextValue(row[1])
	}
	if len(row) > 2 {
		out.lockAcquired = postgresWireBoolValue(row[2])
	}
	if strings.Contains(sql, "pg_try_advisory_xact_lock") && len(row) > 0 {
		out.acquired = postgresWireBoolValue(row[0])
	}
	return out, nil
}
