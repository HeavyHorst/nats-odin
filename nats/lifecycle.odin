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

force_reconnect :: proc(c: ^Connection) -> Error {
	if c.state != .Ready || c.drain_phase != .None || ws_stopping(c) || c.pool == nil || c.pool.options.max_attempts == 0 { return .Invalid_State }
	stop(c, .Disconnected)
	return .None
}
