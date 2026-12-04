package jetstream

import "../nats"
import "core:fmt"
import "core:strings"

// Route owns its prefix and can be copied into a bucket or pending operation.
// The zero value uses the standard JetStream endpoint.
Route :: distinct Route_State
@(private) ROUTE_MAX_PREFIX :: 128
@(private) Route_State :: struct {
	bytes: [ROUTE_MAX_PREFIX]byte,
	length: int,
	domain: bool,
	trace: Client_Trace,
}
@(private) DEFAULT_API_PREFIX :: "$JS.API"
// Allow a filtered consumer endpoint with two names and a full filter.
@(private) Routed_Subject_Buffer :: [ROUTE_MAX_PREFIX + len(".CONSUMER.CREATE...") + 2 * 128 + 512]byte
@(private) RPC_Target :: struct { subject: string, trace: Client_Trace }

route_prefix :: proc(prefix: string) -> (Route, nats.Error) {
	text := strings.trim_suffix(prefix, ".")
	r: Route
	if len(text) == 0 || len(text) > len(r.bytes) || !valid_filter(text) || strings.contains_any(text, "*>") {
		return {}, .Invalid_Argument
	}
	if text != DEFAULT_API_PREFIX { r.length = copy(r.bytes[:], text) }
	return r, .None
}

route_domain :: proc(domain: string) -> (Route, nats.Error) {
	if !valid_domain_token(domain) || len(domain) > ROUTE_MAX_PREFIX - len("$JS..API") ||
	   domain == "ACK" || domain == "FC" || domain == "SNAPSHOT" || domain == "EVENT" {
		return {}, .Invalid_Argument
	}
	buf: [ROUTE_MAX_PREFIX]byte
	r, err := route_prefix(fmt.bprintf(buf[:], "$JS.%s.API", domain))
	r.domain = err == .None
	return r, err
}

// A domain is a literal subject token, not a stream or consumer name.
@(private)
valid_domain_token :: proc(token: string) -> bool {
	return valid_filter(token) && !strings.contains_any(token, ".*>")
}

@(private)
api_subject :: proc(buf: ^Routed_Subject_Buffer, route: Route, suffix: string, args: ..any) -> RPC_Target {
	return {routed_subject(buf, route, suffix, ..args), route.trace}
}

@(private)
routed_subject :: proc(buf: ^Routed_Subject_Buffer, route: Route, suffix: string, args: ..any) -> string {
	r := route
	prefix := string(r.bytes[:r.length]) if r.length != 0 else DEFAULT_API_PREFIX
	n := copy(buf[:], prefix)
	buf[n] = '.'
	return string(buf[:n+1+len(fmt.bprintf(buf[n+1:], suffix, ..args))])
}
