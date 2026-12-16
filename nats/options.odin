package nats

import "core:encoding/json"
import "core:net"
import "core:strings"
import "core:time"

// Options and callback data are borrowed through .Closed.
Client_Options :: struct {
	name, inbox_prefix: string,
	no_echo: bool,
	// Bytes including headers. Zero selects 1 MiB for ordinary deliveries.
	max_in_payload: int,
	// Combined queued and in-flight writes. Zero selects 2 MiB.
	max_pending: int,
	// WebSocket only. Request per-message DEFLATE without context takeover.
	compression: bool,
	// WebSocket only. Override the URL's upgrade target for a reverse proxy;
	// an initial slash is optional. Use an escaped path and optional query.
	proxy_path: string,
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
