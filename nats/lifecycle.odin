package nats

Lifecycle_Event :: enum { Connected, Disconnected, Reconnected, Closed, Discovered_Servers, Lame_Duck }
Lifecycle_Handler :: #type proc(c: ^Connection, event: Lifecycle_Event, err: Error, user_data: rawptr)

// Register before connect to observe the entire lifecycle. Callbacks run on nbio's thread.
set_lifecycle_handler :: proc(c: ^Connection, handler: Lifecycle_Handler, user_data: rawptr = nil) {
	c.lifecycle, c.lifecycle_data = handler, user_data
}

@(private)
emit_lifecycle :: proc(c: ^Connection, event: Lifecycle_Event, err := Error.None) {
	if c.lifecycle != nil { c.lifecycle(c, event, err, c.lifecycle_data) }
}

// One-shot notification for operations waiting between requests. The caller
// owns the node at a stable address until it is removed or notified. Link it
// at most once, and do not register it from a Ready notification. A terminal
// notification runs before the public Closed event; Ready runs on reconnect.
Connection_Waiter :: struct {
	next: ^Connection_Waiter,
	handler: proc(c: ^Connection, ready: bool, data: rawptr),
	data: rawptr,
	terminal_only: bool,
}

add_connection_waiter :: proc(c: ^Connection, waiter: ^Connection_Waiter) {
	waiter.next = c.waiters
	c.waiters = waiter
}

remove_connection_waiter :: proc(c: ^Connection, waiter: ^Connection_Waiter) {
	link := &c.waiters
	for link^ != nil {
		if link^ == waiter { link^ = waiter.next; waiter.next = nil; return }
		link = &link^.next
	}
}

@(private)
notify_connection_waiters :: proc(c: ^Connection, ready: bool) {
	for c.waiters != nil && (!ready || c.state == .Ready) {
		waiter := c.waiters
		if ready {
			for waiter != nil && waiter.terminal_only { waiter = waiter.next }
			if waiter == nil { return }
		}
		remove_connection_waiter(c, waiter)
		waiter.handler(c, ready, waiter.data)
	}
}

force_reconnect :: proc(c: ^Connection) -> Error {
	if c.state != .Ready || c.drain_phase != .None || ws_stopping(c) || c.pool == nil || c.pool.options.max_attempts == 0 { return .Invalid_State }
	stop(c, .Disconnected)
	return .None
}
