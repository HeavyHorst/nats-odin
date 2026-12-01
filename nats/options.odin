package nats

import "core:encoding/json"
import "core:time"
import "core:net"
import "core:strings"

// Options and callback data are borrowed through .Closed.
Client_Options :: struct {
	name, inbox_prefix: string,
	no_echo: bool,
	credentials: proc(data: rawptr) -> Auth,
	// Write a raw 64-byte Ed25519 signature. Return a public NKey and/or a user JWT.
	sign: proc(nonce: string, output: ^[64]byte, data: rawptr) -> (public_key, jwt: string, ok: bool),
	resolve: proc(host: string, endpoint: net.Endpoint, data: rawptr) -> (net.Endpoint, bool),
	// Optional synchronous dialer. It must respect timeout and transfers the
	// connected socket to the client on .None. Subsequent I/O still uses nbio.
	dial: proc(endpoint: net.Endpoint, timeout: time.Duration, data: rawptr) -> (net.TCP_Socket, Error),
	user_data: rawptr,
}

Statistics :: struct { in_messages, in_bytes, out_messages, out_bytes, reconnects: u64 }
Server_Info :: struct { id, name, version, cluster: string, client_id: u64, endpoint: net.Endpoint }

stats :: proc(c: ^Connection) -> Statistics { return c.statistics }
// Monotonic start of the current delivery session, if still accepting delivery.
delivery_session :: proc(c: ^Connection) -> (time.Tick, bool) {
	return c.ready_at, c.state == .Ready && c.drain_phase == .None && !ws_stopping(c)
}
last_error :: proc(c: ^Connection) -> Error { return c.last_error }
// Strings are borrowed until the next connection attempt or close.
server_info :: proc(c: ^Connection) -> Server_Info { return c.server }
buffered :: proc(c: ^Connection) -> int {
	return len(c.pending) + len(c.in_flight) + (len(c.pool.pending) if c.pool != nil else 0)
}

// Same as flush, but returns the round-trip interval for its own PING.
RTT_Handler :: #type proc(c: ^Connection, duration: time.Duration, err: Error, data: rawptr)
rtt :: proc(c: ^Connection, handler: RTT_Handler, data: rawptr = nil, timeout := 5 * time.Second) -> Error {
	if handler == nil { return .Invalid_Argument }
	probe := new_clone(RTT_Probe{time.tick_now(), handler, data})
	err := flush(c, proc(c: ^Connection, err: Error, data: rawptr) {
		p := (^RTT_Probe)(data)^
		free((^RTT_Probe)(data))
		p.handler(c, time.tick_since(p.start) if err == .None else 0, err, p.data)
	}, probe, timeout)
	if err != .None { free(probe) }
	return err
}

@(private) RTT_Probe :: struct { start: time.Tick, handler: RTT_Handler, data: rawptr }

@(private)
clear_server_info :: proc(c: ^Connection) {
	delete(c.server.id)
	delete(c.server.name)
	delete(c.server.version)
	delete(c.server.cluster)
	c.server = {endpoint = c.server.endpoint}
}

@(private)
receive_server_update :: proc(c: ^Connection, wire: string) {
	info: struct { ldm: bool, max_payload: Maybe(int) }
	if json.unmarshal_string(wire, &info, .JSON) != nil { return }
	if limit, present := info.max_payload.?; present && limit >= 0 { c.max_payload = limit }
	if info.ldm && !c.lame_duck {
		c.lame_duck = true
		if c.state == .Ready { emit_lifecycle(c, .Lame_Duck) }
	}
}

@(private)
same_target :: proc(a, b: Server_Target) -> bool {
	return a.endpoint == b.endpoint && (a.endpoint.address != nil || strings.equal_fold(a.host, b.host))
}
