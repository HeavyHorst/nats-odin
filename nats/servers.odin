package nats

import "core:encoding/json"
import "core:mem"
import "core:net"
import "core:strings"
import "core:time"

// URL seeds enable discovery and reconnect by default. Auth is passed separately.
connect_urls :: proc(c: ^Connection, urls: []string, timeout := 5 * time.Second, auth: Auth = nil, tls: Maybe(TLS_Options) = nil, reconnect: Maybe(Reconnect_Options) = nil, heartbeat := DEFAULT_HEARTBEAT, client := Client_Options{}) -> Error {
	if len(urls) == 0 || len(urls) > MAX_SERVERS { return .Invalid_Argument }
	targets: [MAX_SERVERS]Server_Target
	proxy_target: [1024]byte
	tls := tls
	websocket, secure_ws := false, false
	for url, i in urls {
		authority := strings.trim_space(url)
		ws, secure, path := false, false, ""
		if split := strings.index(authority, "://"); split >= 0 {
			scheme := authority[:split]
			ws, secure = scheme == "ws" || scheme == "wss", scheme == "wss"
			if !ws && scheme != "nats" && scheme != "tls" { return .Invalid_Argument }
			if scheme == "tls" && tls == nil { tls = TLS_Options{} }
			authority = authority[split + 3:]
		}
		if i == 0 { websocket, secure_ws = ws, secure }
		if ws != websocket || (ws && secure != secure_ws) { return .Invalid_Argument }
		if ws {
			if at := strings.index_any(authority, "/?"); at >= 0 { authority, path = authority[:at], authority[at:] }
			if client.proxy_path != "" {
				path = client.proxy_path
				if !strings.has_prefix(path, "/") {
					if len(path) >= len(proxy_target) { return .Invalid_Argument }
					proxy_target[0] = '/'
					copy(proxy_target[1:], path)
					path = string(proxy_target[:1+len(path)])
				}
			}
			if len(path) > 1024 || strings.contains(path, "#") { return .Invalid_Argument }
			if strings.has_prefix(path, "?") { return .Invalid_Argument } // Use /?query for the root path.
		}
		target, ok := parse_target(strings.trim_suffix(authority, "/"))
		if !ok { return .Invalid_Argument }
		if ws {
			target.ws_authority, target.ws_path = authority, path
			port := authority[strings.last_index_byte(authority, ':') + 1:]
			if port == authority || strings.contains(port, "]") { target.endpoint.port = 443 if secure else 80 }
		}
		targets[i] = target
	}
	if websocket {
		if !secure_ws && tls != nil { return .Invalid_Argument }
		if secure_ws {
			options := tls.? or_else TLS_Options{}
			options.handshake_first = true
			tls = options
		}
	}
	return connect_targets(c, targets[:len(urls)], timeout, auth, tls, reconnect, heartbeat, true, client)
}

// Number of distinct configured and advertised targets currently in the pool.
server_count :: proc(c: ^Connection) -> int {
	if c.pool != nil { return c.pool.count }
	return 0 if c.state == .Idle || c.state == .Closed else 1
}

@(private)
Server_Target :: struct {
	endpoint: net.Endpoint, // Address is nil for a DNS name; port is always set.
	host, tls_name: string,
	ws_authority, ws_path: string,
}

@(private)
parse_target :: proc(authority: string) -> (target: Server_Target, ok: bool) {
	if authority == "" || len(authority) > 261 || strings.contains_any(authority, "/?#@%") { return }
	for ch in authority { if ch <= ' ' || ch > '~' { return } }
	host := authority
	port := 4222
	if authority[0] == '[' {
		end := strings.index_byte(authority, ']')
		if end < 0 { return }
		host = authority[1:end]
		if _, ipv6 := net.parse_ip6_address(host); !ipv6 { return }
		if end + 1 < len(authority) {
			if authority[end + 1] != ':' { return }
			value, valid := decimal(authority[end + 2:])
			if !valid || value == 0 || value > 65535 { return }
			port = int(value)
		}
	} else if split := strings.index_byte(authority, ':'); split >= 0 {
		value, valid := decimal(authority[split + 1:])
		if !valid || value == 0 || value > 65535 { return }
		host, port = authority[:split], int(value)
	}
	parsed, err := net.parse_hostname_or_endpoint(host)
	if err != .None { return }
	addr: net.Address
	if ip, numeric := parsed.(net.Endpoint); numeric { addr = ip.address }
	return Server_Target{endpoint = {addr, port}, host = host}, true
}

@(private)
add_target :: proc(pool: ^Server_Pool, target: Server_Target) {
	if pool.count == MAX_SERVERS { return }
	for existing in pool.servers[:pool.count] {
		if same_target(existing, target) { return }
	}
	entry := target
	entry.host = strings.clone(target.host)
	entry.tls_name = strings.clone(target.tls_name)
	entry.ws_authority, entry.ws_path = strings.clone(target.ws_authority), strings.clone(target.ws_path)
	pool.servers[pool.count] = entry
	pool.count += 1
}

@(private)
free_target :: proc(target: Server_Target) {
	delete(target.host)
	delete(target.tls_name)
	delete(target.ws_authority)
	delete(target.ws_path)
}

@(private)
target_tls :: proc(target: Server_Target, options: TLS_Options) -> (^TLS_Transport, Error) {
	options := options
	if options.server_name == "" {
		options.server_name = target.tls_name if target.tls_name != "" else target.host
		if options.server_name == "" && target.endpoint.address != nil {
			name := net.address_to_string(target.endpoint.address, context.allocator)
			defer delete(name)
			options.server_name = name
			return tls_init(options)
		}
	}
	return tls_init(options)
}

@(private)
clear_advertised :: proc(pool: ^Server_Pool) {
	for url in pool.advertised { delete(url) }
	delete(pool.advertised)
	pool.advertised = nil
}

@(private)
receive_advertisement :: proc(c: ^Connection, data: string) {
	pool := c.pool
	if pool == nil || pool.options.no_discovery || (c.tls != nil && !c.tls.established) { return }
	info: struct { connect_urls: []string }
	scratch: mem.Dynamic_Arena
	mem.dynamic_arena_init(&scratch, block_size = 4096)
	defer mem.dynamic_arena_destroy(&scratch)
	if json.unmarshal_string(data, &info, .JSON, mem.dynamic_arena_allocator(&scratch)) != nil { return }
	advertised := info.connect_urls // The broker selects addresses for this transport.
	if len(advertised) == 0 { return }
	clear_advertised(pool)
	urls: [MAX_SERVERS]string
	count := 0
	for url in advertised {
		if _, ok := parse_target(url); !ok { continue }
		duplicate := false
		for known in urls[:count] { duplicate |= strings.equal_fold(known, url) }
		if duplicate { continue }
		urls[count] = strings.clone(url)
		count += 1
		if count == len(urls) { break }
	}
	if count == 0 { return }
	pool.advertised = make([]string, count)
	copy(pool.advertised, urls[:count])
	if c.state == .Ready && update_discovered(pool) { emit_lifecycle(c, .Discovered_Servers) }
}

@(private)
update_discovered :: proc(pool: ^Server_Pool) -> (added: bool) {
	if len(pool.advertised) == 0 { return false }
	defer clear_advertised(pool)
	targets: [MAX_SERVERS]Server_Target
	for url, i in pool.advertised {
		targets[i], _ = parse_target(url)
	}
	current := pool.servers[pool.current]
	// Advertisements used in a TLS pool came from an authenticated transport.
	tls_name := ""
	if pool.tls != nil { tls_name = current.host if current.endpoint.address == nil else current.tls_name }
	kept := pool.configured
	for i in pool.configured..<pool.count {
		existing := pool.servers[i]
		active := i == pool.current
		advertised := false
		for target in targets[:len(pool.advertised)] { advertised |= same_target(existing, target) }
		if active || advertised {
			if advertised && existing.endpoint.address != nil && existing.tls_name == "" {
				existing.tls_name = strings.clone(tls_name)
			}
			if active { pool.current = kept }
			pool.servers[kept] = existing
			kept += 1
		} else {
			free_target(existing)
		}
	}
	pool.count = kept
	for target, i in targets[:len(pool.advertised)] {
		target := target
		if current.ws_authority != "" { target.ws_authority, target.ws_path = pool.advertised[i], current.ws_path }
		if target.endpoint.address != nil { target.tls_name = tls_name }
		add_target(pool, target)
	}
	return pool.count > kept
}
