package nats

import "core:c"
import "core:crypto"
import "core:nbio"
import "core:strings"

// DNS names are checked against the certificate and sent as SNI. An IP literal
// is checked against the IP SAN instead. An empty CA file uses system roots.
TLS_Options :: struct {
	server_name, ca_file: string,
	handshake_first: bool,
	certificate_file, private_key_file: string, // Optional client identity (PEM).
	require_x25519_mlkem768: bool, // TLS 1.3 hybrid key exchange only (OpenSSL 3.5+).
}

@(private)
TLS_Transport :: struct {
	session, network: rawptr,
	handshake_first, established, pumping: bool,
	nonce: string,
	written: int,
	outgoing: [32 * 1024]byte,
}

@(private) TLS_RECORD :: 16 * 1024
@(private) SSL_WANT_READ :: 2
@(private) SSL_WANT_WRITE :: 3
@(private) SSL_ZERO_RETURN :: 6

@(private)
tls_init :: proc(options: TLS_Options) -> (transport: ^TLS_Transport, err: Error) {
	if options.server_name == "" || strings.contains(options.server_name, "\x00") ||
	   (options.certificate_file == "") != (options.private_key_file == "") { return nil, .Invalid_Argument }
	paths := [3]string{options.ca_file, options.certificate_file, options.private_key_file}
	for path in paths {
		if strings.contains(path, "\x00") { return nil, .Invalid_Argument }
	}
	ctx := SSL_CTX_new(TLS_client_method())
	if ctx == nil { return nil, .TLS }
	defer SSL_CTX_free(ctx)
	SSL_CTX_set_verify(ctx, 1, nil) // SSL_VERIFY_PEER.
	minimum: c.long = 0x0303 // TLS 1.2
	if options.require_x25519_mlkem768 {
		minimum = 0x0304 // TLS 1.3
		// SSL_CTX_set1_groups_list: offer no classical fallback group.
		group: cstring = "X25519MLKEM768"
		if SSL_CTX_ctrl(ctx, 92, 0, rawptr(group)) != 1 { return nil, .TLS }
	}
	if SSL_CTX_ctrl(ctx, 123, minimum, nil) != 1 { return nil, .TLS }
	if options.ca_file == "" {
		if SSL_CTX_set_default_verify_paths(ctx) != 1 { return nil, .TLS }
	} else {
		path := strings.clone_to_cstring(options.ca_file)
		defer delete(path)
		if SSL_CTX_load_verify_locations(ctx, path, nil) != 1 { return nil, .TLS }
	}
	if options.certificate_file != "" {
		cert := strings.clone_to_cstring(options.certificate_file)
		key := strings.clone_to_cstring(options.private_key_file)
		defer delete(cert)
		defer delete(key)
		SSL_CTX_set_default_passwd_cb(ctx, no_private_key_password)
		if SSL_CTX_use_certificate_chain_file(ctx, cert) != 1 ||
		   SSL_CTX_use_PrivateKey_file(ctx, key, 1) != 1 || SSL_CTX_check_private_key(ctx) != 1 {
			return nil, .TLS
		}
	}
	ssl := SSL_new(ctx)
	if ssl == nil { return nil, .TLS }
	defer if err != .None { SSL_free(ssl) }
	name := strings.clone_to_cstring(options.server_name)
	defer delete(name)
	if X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name) != 1 {
		ERR_clear_error()
		if SSL_set1_host(ssl, name) != 1 || SSL_ctrl(ssl, 55, 0, rawptr(name)) != 1 { return nil, .TLS }
	}
	SSL_set_connect_state(ssl)
	internal, network: rawptr
	if BIO_new_bio_pair(&internal, 64 * 1024, &network, 64 * 1024) != 1 { return nil, .TLS }
	SSL_set_bio(ssl, internal, internal)
	return new_clone(TLS_Transport{session = ssl, network = network, handshake_first = options.handshake_first}), .None
}

@(private)
no_private_key_password :: proc "c" (_: rawptr, _: c.int, _: c.int, _: rawptr) -> c.int { return 0 }

@(private)
tls_destroy :: proc(tls: ^TLS_Transport) {
	delete(tls.nonce)
	SSL_free(tls.session) // Owns the internal end of the BIO pair.
	BIO_free(tls.network)
	free(tls)
}

@(private)
tls_receive :: proc(connection: ^Connection, encrypted: []byte) {
	if BIO_write(connection.tls.network, raw_data(encrypted), c.int(len(encrypted))) != c.int(len(encrypted)) {
		stop(connection, .TLS)
		return
	}
	tls_pump(connection)
}

@(private)
tls_pump :: proc(connection: ^Connection, read := true) {
	tls := connection.tls
	if tls.pumping || connection.state == .Closing { return }
	tls.pumping = true
	defer {
		tls.pumping = false
		finish_close(connection)
	}
	if !tls.established {
		assert(connection.state == .TLS_Handshake)
		ERR_clear_error()
		result := SSL_do_handshake(tls.session)
		if result != 1 {
			tls_check_result(connection, result)
			tls_send_wire(connection)
			return
		}
		tls.established = true
		if connection.ws != nil {
			start_ws_upgrade(connection)
		} else if tls.handshake_first {
			connection.state = .Await_Info
		} else {
			begin_connect(connection, tls.nonce)
			delete(tls.nonce)
			tls.nonce = ""
		}
	}
	if connection.state == .Closing { return }
	if read { tls_read(connection) }
	if connection.state == .Closing { return }
	// Do not advance the application write while the wire buffer is borrowed.
	if !connection.sending {
		if BIO_ctrl_pending(tls.network) == 0 { tls_write(connection) }
		tls_send_wire(connection)
	}
	if connection.state != .Closing && BIO_ctrl_pending(tls.network) == 0 { finish_ws_close(connection) }
}

@(private)
tls_read :: proc(connection: ^Connection) {
	buffer: [TLS_RECORD]byte = ---
	for connection.state != .Closing && (connection.ws == nil || connection.ws.phase != .Echo_Close) {
		ERR_clear_error()
		count := SSL_read(connection.tls.session, &buffer, c.int(len(buffer)))
		if count <= 0 { tls_check_result(connection, count); return }
		receive_transport(connection, buffer[:int(count)])
	}
}

@(private)
tls_write :: proc(connection: ^Connection) {
	tls := connection.tls
	if len(connection.in_flight) == 0 {
		if len(connection.pending) == 0 { return }
		connection.pending, connection.in_flight = connection.in_flight, connection.pending
		connection.wipe_send, connection.wipe_pending = connection.wipe_pending, false
	}
	input := connection.in_flight[tls.written:][:min(TLS_RECORD, len(connection.in_flight) - tls.written)]
	ERR_clear_error()
	count := SSL_write(tls.session, raw_data(input), c.int(len(input)))
	if count <= 0 { tls_check_result(connection, count); return }
	assert(int(count) == len(input))
	tls.written += int(count)
	if tls.written == len(connection.in_flight) {
		if connection.wipe_send { crypto.zero_explicit(raw_data(connection.in_flight), len(connection.in_flight)) }
		connection.wipe_send = false
		clear(&connection.in_flight)
		tls.written = 0
	}
}

@(private)
tls_send_wire :: proc(connection: ^Connection) {
	if connection.state == .Closing || connection.sending { return }
	tls := connection.tls
	if BIO_ctrl_pending(tls.network) == 0 { return }
	count := BIO_read(tls.network, &tls.outgoing, c.int(len(tls.outgoing)))
	if count <= 0 { stop(connection, .TLS); return }
	connection.sending = true
	nbio.send_poly(connection.socket, {tls.outgoing[:int(count)]}, connection, tls_on_send, all = true)
}

@(private)
tls_on_send :: proc(op: ^nbio.Operation, connection: ^Connection) {
	assert(connection.sending)
	connection.sending = false
	if connection.state == .Closing { finish_close(connection) }
	else if op.send.err != nil { stop(connection, .IO) }
	else { tls_pump(connection) }
}

@(private)
tls_check_result :: proc(connection: ^Connection, result: c.int) {
	switch SSL_get_error(connection.tls.session, result) {
	case SSL_WANT_READ, SSL_WANT_WRITE:
	case SSL_ZERO_RETURN: stop(connection, .Disconnected)
	case: stop(connection, .TLS)
	}
}

foreign import ssl "system:ssl"
foreign import libcrypto "system:crypto"

@(private)
foreign ssl {
	TLS_client_method :: proc "c" () -> rawptr ---
	SSL_CTX_new :: proc "c" (method: rawptr) -> rawptr ---
	SSL_CTX_free :: proc "c" (ctx: rawptr) ---
	SSL_CTX_ctrl :: proc "c" (ctx: rawptr, command: c.int, value: c.long, arg: rawptr) -> c.long ---
	SSL_CTX_set_verify :: proc "c" (ctx: rawptr, mode: c.int, callback: rawptr) ---
	SSL_CTX_set_default_verify_paths :: proc "c" (ctx: rawptr) -> c.int ---
	SSL_CTX_load_verify_locations :: proc "c" (ctx: rawptr, file, path: cstring) -> c.int ---
	SSL_CTX_use_certificate_chain_file :: proc "c" (ctx: rawptr, file: cstring) -> c.int ---
	SSL_CTX_use_PrivateKey_file :: proc "c" (ctx: rawptr, file: cstring, kind: c.int) -> c.int ---
	SSL_CTX_check_private_key :: proc "c" (ctx: rawptr) -> c.int ---
	SSL_CTX_set_default_passwd_cb :: proc "c" (ctx: rawptr, callback: proc "c" (rawptr, c.int, c.int, rawptr) -> c.int) ---
	SSL_new :: proc "c" (ctx: rawptr) -> rawptr ---
	SSL_free :: proc "c" (session: rawptr) ---
	SSL_get0_param :: proc "c" (session: rawptr) -> rawptr ---
	SSL_set1_host :: proc "c" (session: rawptr, host: cstring) -> c.int ---
	SSL_ctrl :: proc "c" (session: rawptr, command: c.int, value: c.long, arg: rawptr) -> c.long ---
	SSL_set_connect_state :: proc "c" (session: rawptr) ---
	SSL_set_bio :: proc "c" (session, read_bio, write_bio: rawptr) ---
	SSL_do_handshake :: proc "c" (session: rawptr) -> c.int ---
	SSL_get_error :: proc "c" (session: rawptr, result: c.int) -> c.int ---
	SSL_read :: proc "c" (session, buffer: rawptr, length: c.int) -> c.int ---
	SSL_write :: proc "c" (session, buffer: rawptr, length: c.int) -> c.int ---
}

@(private)
foreign libcrypto {
	ERR_clear_error :: proc "c" () ---
	X509_VERIFY_PARAM_set1_ip_asc :: proc "c" (param: rawptr, ip: cstring) -> c.int ---
	BIO_new_bio_pair :: proc "c" (first: ^rawptr, first_size: uint, second: ^rawptr, second_size: uint) -> c.int ---
	BIO_ctrl_pending :: proc "c" (bio: rawptr) -> uint ---
	BIO_free :: proc "c" (bio: rawptr) -> c.int ---
	BIO_read :: proc "c" (bio, buffer: rawptr, length: c.int) -> c.int ---
	BIO_write :: proc "c" (bio, buffer: rawptr, length: c.int) -> c.int ---
}
