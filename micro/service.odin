package micro

import "../nats"
import "core:crypto"
import "core:fmt"
import "core:mem"
import "core:strings"
import "core:time"
import "core:unicode/utf8"

@(private) MAX_ENDPOINTS :: 16
@(private) CONTROL_PREFIX :: "$SRV."
@(private) VERBS :: [?]string{"PING", "INFO", "STATS"}

Config :: struct {
	name, version, description: string,
	metadata: map[string]string,
	queue_group: string,
	queue_group_disabled: bool,
}

Endpoint_Config :: struct {
	name, subject: string, // Empty subject defaults to name.
	handler: Handler,
	user_data: rawptr,
	metadata: map[string]string,
	queue_group: string,
	queue_group_disabled: bool,
}

Handler :: #type proc(request: ^Request, user_data: rawptr)

// Zero-initialize and keep at a stable address until stop succeeds and any
// current handler returns. Use only on the connection's nbio loop thread.
// Do not modify these fields directly. Stop before reusing the connection.
Service :: struct {
	connection: ^nats.Connection,
	config: Config,
	allocator: mem.Allocator,
	id_bytes: [32]byte,
	started: time.Time,
	controls: [9]nats.Subscription_ID,
	endpoints: [MAX_ENDPOINTS]Endpoint,
	count: int,
	active, dispatching: bool,
}

@(private) Endpoint :: struct {
	service: ^Service,
	config: Endpoint_Config,
	sid: nats.Subscription_ID,
	requests, errors, processing_ns: i64,
	last_error: [512]byte,
	last_error_len: int,
}

// Register the initial endpoints and unqueued discovery subscriptions. Config
// strings and metadata are copied; handler user data remains caller-owned.
// Up to 16 endpoints; names, versions and queue groups are at most 128 bytes,
// subjects and descriptions at most 512 bytes. Each metadata map permits up
// to 16 entries and 1024 total key/value bytes. Text must be valid UTF-8.
// A successful start queues subscriptions; flush this connection before relying
// on discovery, including after reconnect. INFO and STATS omit endpoints with
// correlated subscription rejections. Unattributed broker errors (such as a
// subscription limit) still require the application's NATS server error handler.
// After a failed start, call stop before discarding the Service: if rollback
// hit backpressure, stop must be retried or the connection closed first.
start :: proc(s: ^Service, c: ^nats.Connection, config: Config, endpoints: []Endpoint_Config = nil) -> (err: nats.Error) {
	if s == nil || c == nil { return .Invalid_Argument }
	if s.connection != nil || s.dispatching || c.state != .Ready { return .Invalid_State }
	if !valid_name(config.name) || !valid_version(config.version) ||
	   len(config.description) > 512 || !utf8.valid_string(config.description) ||
	   !valid_queue(config.queue_group) || !valid_metadata(config.metadata) || len(endpoints) > MAX_ENDPOINTS {
		return .Invalid_Argument
	}
	for endpoint, i in endpoints {
		if !valid_endpoint(endpoint) { return .Invalid_Argument }
		for previous in endpoints[:i] {
			if previous.name == endpoint.name { return .Invalid_Argument }
		}
	}
	s.connection, s.allocator = c, context.allocator
	s.config = config
	s.config.name = strings.clone(config.name)
	s.config.version = strings.clone(config.version)
	s.config.description = strings.clone(config.description)
	s.config.queue_group = strings.clone(config.queue_group)
	s.config.metadata = clone_metadata(config.metadata)
	random: [16]byte
	crypto.rand_bytes(random[:])
	digits := "0123456789abcdef"
	for b, i in random {
		s.id_bytes[2*i], s.id_bytes[2*i+1] = digits[b >> 4], digits[b & 15]
	}
	s.started = time.now()
	defer if err != .None { _ = stop(s) }
	s.active = true
	for endpoint in endpoints { add_endpoint(s, endpoint) or_return }
	for verb, i in VERBS {
		buf: [256]byte
		global := fmt.bprintf(buf[:], "%s%s", CONTROL_PREFIX, verb)
		s.controls[3*i] = nats.subscribe(c, global, handle_control, s) or_return
		kind := fmt.bprintf(buf[:], "%s%s.%s", CONTROL_PREFIX, verb, s.config.name)
		s.controls[3*i+1] = nats.subscribe(c, kind, handle_control, s) or_return
		instance := fmt.bprintf(buf[:], "%s%s.%s.%s", CONTROL_PREFIX, verb, s.config.name, service_id(s))
		s.controls[3*i+2] = nats.subscribe(c, instance, handle_control, s) or_return
	}
	return .None
}

// Return the active service's ID, borrowed until stop. The ID is stable across
// reconnects and changes on each start; it is an opaque token, not a Go NUID.
service_id :: proc(s: ^Service) -> string {
	return string(s.id_bytes[:]) if s != nil && s.active else ""
}

// Add an endpoint to a running service. Names must be unique within the service.
// An explicit endpoint queue overrides the service queue (default "q");
// queue_group_disabled disables queueing at the level where it is set.
add_endpoint :: proc(s: ^Service, config: Endpoint_Config) -> nats.Error {
	if s == nil || !s.active { return .Invalid_State }
	if !valid_endpoint(config) { return .Invalid_Argument }
	for endpoint in s.endpoints[:s.count] { if endpoint.config.name == config.name { return .Invalid_Argument } }
	if s.count == MAX_ENDPOINTS { return .Backpressure }
	subject := config.subject if config.subject != "" else config.name
	queue := config.queue_group
	if config.queue_group_disabled {
		queue = ""
	} else if queue == "" && !s.config.queue_group_disabled {
		queue = s.config.queue_group if s.config.queue_group != "" else "q"
	}
	endpoint := &s.endpoints[s.count]
	sid := nats.subscribe(s.connection, subject, handle_endpoint, endpoint, queue) or_return
	context.allocator = s.allocator
	endpoint^ = {service = s, sid = sid, config = config}
	endpoint.config.name = strings.clone(config.name)
	endpoint.config.subject = strings.clone(subject)
	endpoint.config.queue_group = strings.clone(queue)
	endpoint.config.metadata = clone_metadata(config.metadata)
	s.count += 1
	return .None
}

// Stop locally immediately, dropping subsequent deliveries rather than draining.
// Does not close or flush the shared connection. A handler already running can
// still respond. On backpressure or reconnect, keep s alive and retry after
// driving the loop, or close the connection, wait for .Closed and call stop.
// Calling stop on an already stopped service succeeds.
stop :: proc(s: ^Service) -> nats.Error {
	if s == nil { return .Invalid_Argument }
	c := s.connection
	if c == nil { return .None }
	s.active = false
	if c.state != .Closed {
		for &sid in s.controls { detach(c, &sid) or_return }
		for &endpoint in s.endpoints[:s.count] { detach(c, &endpoint.sid) or_return }
	}
	context.allocator = s.allocator
	for endpoint in s.endpoints[:s.count] {
		delete(endpoint.config.name)
		delete(endpoint.config.subject)
		delete(endpoint.config.queue_group)
		free_metadata(endpoint.config.metadata)
	}
	delete(s.config.name)
	delete(s.config.version)
	delete(s.config.description)
	delete(s.config.queue_group)
	free_metadata(s.config.metadata)
	s^ = {dispatching = s.dispatching}
	return .None
}

@(private)
detach :: proc(c: ^nats.Connection, sid: ^nats.Subscription_ID) -> nats.Error {
	if sid^ == 0 { return .None }
	err := nats.unsubscribe(c, sid^)
	if err != .None && err != .Invalid_Argument { return err }
	sid^ = 0
	return .None
}

@(private)
handle_endpoint :: proc(c: ^nats.Connection, message: nats.Message, data: rawptr) {
	ep := (^Endpoint)(data)
	s := ep.service
	if !s.active { return }
	started := time.tick_now()
	request := Request{connection = c, message = message}
	s.dispatching = true
	ep.config.handler(&request, ep.config.user_data)
	s.dispatching = false
	if !s.active { return } // The handler may have stopped and cleared the service.
	ep.requests += 1
	ep.processing_ns += i64(time.tick_diff(started, time.tick_now()))
	if request.failed {
		ep.errors += 1
		ep.last_error, ep.last_error_len = request.last_error, request.last_error_len
	}
}

@(private) Identity :: struct { name, id, version: string, metadata: map[string]string }
@(private) Ping :: struct { using _: Identity, type: string }
@(private) Info :: struct { using _: Identity, type, description: string, endpoints: []Endpoint_Info }
@(private) Stats :: struct { using _: Identity, type, started: string, endpoints: []Endpoint_Stats }
@(private) Endpoint_Info :: struct { name, subject, queue_group: string, metadata: map[string]string }
@(private) Endpoint_Stats :: struct {
	name, subject, queue_group: string,
	num_requests, num_errors: i64,
	last_error: string,
	processing_time, average_processing_time: i64,
}

@(private)
handle_control :: proc(c: ^nats.Connection, message: nats.Message, data: rawptr) {
	s := (^Service)(data)
	if !s.active || message.reply == "" { return }
	request := Request{connection = c, message = message}
	identity := Identity{s.config.name, service_id(s), s.config.version, s.config.metadata}
	verb, _, _ := strings.partition(message.subject[len(CONTROL_PREFIX):], ".")
	err: nats.Error
	switch verb {
	case "PING":
		err = respond_json(&request, Ping{identity, "io.nats.micro.v1.ping_response"})
	case "INFO":
		items: [MAX_ENDPOINTS]Endpoint_Info
		count := 0
		for &ep in s.endpoints[:s.count] {
			if nats.subscription_error(c, ep.sid) != .None { continue }
			cfg := &ep.config
			items[count] = {cfg.name, cfg.subject, cfg.queue_group, cfg.metadata}
			count += 1
		}
		err = respond_json(&request, Info{identity, "io.nats.micro.v1.info_response", s.config.description, items[:count]})
	case "STATS":
		items: [MAX_ENDPOINTS]Endpoint_Stats
		count := 0
		for &ep in s.endpoints[:s.count] {
			if nats.subscription_error(c, ep.sid) != .None { continue }
			cfg := &ep.config
			avg := ep.processing_ns / ep.requests if ep.requests != 0 else 0
			items[count] = {cfg.name, cfg.subject, cfg.queue_group, ep.requests, ep.errors,
				string(ep.last_error[:ep.last_error_len]), ep.processing_ns, avg}
			count += 1
		}
		dt, ok := time.time_to_datetime(s.started)
		assert(ok)
		buf: [32]byte
		started := fmt.bprintf(buf[:], "%04d-%02d-%02dT%02d:%02d:%02dZ", dt.year, int(dt.month), dt.day, dt.hour, dt.minute, dt.second)
		err = respond_json(&request, Stats{identity, "io.nats.micro.v1.stats_response", started, items[:count]})
	}
	if err != .None { _ = respond_error(&request, "500", "Could not send discovery response") }
}
