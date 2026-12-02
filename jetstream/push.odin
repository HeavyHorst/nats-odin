package jetstream

import "../nats"
import "core:mem"
import "core:nbio"
import "core:strings"
import "core:time"

Push_Error_Handler :: #type proc(c: ^nats.Connection, err: nats.Error, data: rawptr)
Push_Bind_Handler :: #type proc(c: ^nats.Connection, err: Error, data: rawptr)

// Zero-initialize and keep at a stable address until push_stop succeeds or
// the connection closes. Do not copy an active binding.
Push_Binding :: struct {
	c: ^nats.Connection,
	sid: nats.Subscription_ID,
	binding_pending: bool,
	waiter: nats.Connection_Waiter,
	timer: ^nbio.Operation,
	budget: time.Duration,
	last_activity: time.Tick,
	reconnects: u64,
	flow_control, timed_out: bool,
	on_message: Fetch_Handler,
	on_error: Push_Error_Handler,
	data: rawptr,
}

// Subscribe to a dedicated delivery subject using the same configuration as
// the push consumer. This does not verify the config with the broker; use
// push_bind for an existing durable. The binding never
// acknowledges data messages itself.
push_start :: proc(binding: ^Push_Binding, c: ^nats.Connection, config: Consumer_Config,
	on_message: Fetch_Handler, on_error: Push_Error_Handler, data: rawptr = nil) -> nats.Error {
	if binding.c != nil || binding.binding_pending { return .Invalid_State }
	if on_message == nil || config.deliver_subject == "" || !valid_push_config(config) ||
	   (config.idle_heartbeat != 0 && on_error == nil) { return .Invalid_Argument }
	sid, err := nats.subscribe(c, config.deliver_subject, on_push_message, binding, queue = config.deliver_group)
	if err != .None { return err }
	binding^ = {c = c, sid = sid, budget = config.idle_heartbeat * 2, flow_control = config.flow_control,
		on_message = on_message, on_error = on_error, data = data,
		waiter = {handler = proc(_: ^nats.Connection, _: bool, data: rawptr) {
			clear_push_binding((^Push_Binding)(data))
		}, data = binding, terminal_only = true}}
	nats.add_connection_waiter(c, &binding.waiter)
	if binding.budget != 0 {
		push_activity(binding)
		start_push_timer(binding, binding.budget)
	}
	return .None
}

// Look up an existing durable and subscribe using its broker configuration.
// An empty group requires an ungrouped consumer. The lookup is not a lock:
// serialize concurrent binds to an ungrouped durable and config changes.
// Keep binding and callback data alive through completion. To cancel a pending
// bind, cancel the returned request. Completion runs before data delivery;
// success means SUB was queued locally. Broker permission errors arrive via
// the Core server error handler. Reconnect replays SUB without another lookup.
push_bind :: proc(binding: ^Push_Binding, c: ^nats.Connection, stream, consumer, group: string,
	on_message: Fetch_Handler, on_error: Push_Error_Handler, on_bound: Push_Bind_Handler,
	data: rawptr = nil, timeout := DEFAULT_TIMEOUT, route: Route = {}) -> (nats.Request_ID, nats.Error) {
	if binding.c != nil || binding.binding_pending { return 0, .Invalid_State }
	if on_message == nil || on_bound == nil || !valid_name(stream) || !valid_name(consumer) || len(group) > 996 {
		return 0, .Invalid_Argument
	}
	Pending :: struct {
		binding: ^Push_Binding,
		stream, consumer, group: string,
		on_message: Fetch_Handler,
		on_error: Push_Error_Handler,
		on_bound: Push_Bind_Handler,
		data: rawptr,
		allocator: mem.Allocator,
	}
	p := new_clone(Pending{binding, strings.clone(stream), strings.clone(consumer), strings.clone(group),
		on_message, on_error, on_bound, data, context.allocator})
	binding.binding_pending = true
	id, start_err := consumer_info(c, stream, consumer, proc(c: ^nats.Connection, info: Consumer_Info, err: Error, data: rawptr) {
		p := (^Pending)(data)
		p.binding.binding_pending = false
		result := err
		if result == nil {
			switch {
			case info.stream_name != p.stream || info.name != p.consumer: result = Client_Error.Invalid_Response
			case info.config.deliver_subject == "" || info.config.durable_name != p.consumer: result = Client_Error.Not_Push_Durable
			case info.config.deliver_group != p.group: result = Client_Error.Push_Group_Mismatch
			case p.group == "" && info.push_bound: result = Client_Error.Push_Already_Bound
			case:
				if start := push_start(p.binding, c, info.config, p.on_message, p.on_error, p.data); start != .None { result = start }
			}
		}
		on_bound, callback_data := p.on_bound, p.data
		delete(p.stream, p.allocator); delete(p.consumer, p.allocator); delete(p.group, p.allocator)
		free(p, p.allocator)
		on_bound(c, result, callback_data)
	}, p, timeout, route)
	if start_err != .None {
		binding.binding_pending = false
		delete(p.stream); delete(p.consumer); delete(p.group)
		free(p)
	}
	return id, start_err
}

// Stop local delivery without deleting the consumer. If Core cannot queue
// UNSUB (for example during reconnect), the binding remains active.
push_stop :: proc(binding: ^Push_Binding) -> nats.Error {
	if binding.binding_pending { return .Invalid_State }
	c := binding.c
	if c == nil { return .None }
	if err := nats.unsubscribe(c, binding.sid); err != .None { return err }
	clear_push_binding(binding)
	return .None
}

@(private)
clear_push_binding :: proc(binding: ^Push_Binding) {
	nats.remove_connection_waiter(binding.c, &binding.waiter)
	if binding.timer != nil { nbio.remove(binding.timer) }
	binding^ = {}
}

@(private)
valid_push_config :: proc(config: Consumer_Config) -> bool {
	if config.deliver_subject == "" {
		return config.deliver_group == "" && !config.flow_control && config.idle_heartbeat == 0
	}
	if !valid_filter(config.deliver_subject) || strings.contains_any(config.deliver_subject, "*>") { return false }
	if config.deliver_group != "" {
		if config.idle_heartbeat != 0 || config.flow_control { return false }
		// Leave room for the Core SUB command and its numeric subscription ID.
		if len(config.deliver_group) + len(config.deliver_subject) > 996 { return false }
		for b in transmute([]byte)config.deliver_group { if b <= ' ' || b == 127 { return false } }
	}
	if config.idle_heartbeat == 0 { return !config.flow_control }
	return config.idle_heartbeat >= 100 * time.Millisecond && config.idle_heartbeat <= max(time.Duration) / 2
}

@(private)
push_activity :: proc(binding: ^Push_Binding) {
	binding.last_activity = time.tick_now()
	binding.reconnects = nats.stats(binding.c).reconnects
	binding.timed_out = false
}

@(private)
start_push_timer :: proc(binding: ^Push_Binding, delay: time.Duration) {
	delay := delay
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	binding.timer = nbio.timeout_poly(delay, binding, proc(_: ^nbio.Operation, binding: ^Push_Binding) {
		c := binding.c
		ready_at, active := nats.delivery_session(c)
		if !active { start_push_timer(binding, binding.budget); return }
		if generation := nats.stats(c).reconnects; binding.reconnects != generation {
			binding.last_activity, binding.reconnects, binding.timed_out = ready_at, generation, false
		}
		elapsed := time.tick_diff(binding.last_activity, time.tick_now())
		if elapsed < binding.budget {
			start_push_timer(binding, binding.budget - elapsed)
			return
		}
		start_push_timer(binding, binding.budget)
		if !binding.timed_out {
			binding.timed_out = true
			binding.on_error(c, .Timeout, binding.data)
		}
	})
}

@(private)
on_push_message :: proc(c: ^nats.Connection, msg: nats.Message, data: rawptr) {
	binding := (^Push_Binding)(data)
	status, is_status := wire_status(msg)
	if !is_status || status.code != 100 || strings.has_prefix(msg.reply, "$JS.ACK.") {
		if binding.budget != 0 { push_activity(binding) }
		binding.on_message(c, msg, binding.data)
		return
	}
	reply := ""
	switch status.description {
	case "Idle Heartbeat":
		if msg.reply != "" { return }
		reply, _ = nats.header_value(msg, "Nats-Consumer-Stalled")
	case "FlowControl Request":
		if msg.reply == "" { return }
		reply = msg.reply
	case: return
	}
	if binding.budget != 0 { push_activity(binding) }
	if !binding.flow_control || !strings.has_prefix(reply, "$JS.FC.") { return }
	// A stalled heartbeat can retry an FC response that hit local backpressure.
	// Publishing may close the connection inline; do not touch the binding afterward.
	_ = nats.publish(c, reply, nil)
}
