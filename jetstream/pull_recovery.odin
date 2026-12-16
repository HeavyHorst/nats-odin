package jetstream

import "../nats"
import "core:nbio"
import "core:time"

// The broker invalidated this pull's remaining credit on the old leader.
@(private)
pull_interrupted :: proc(err: Error, include_shutdown := true) -> bool {
	status, ok := err.(Status)
	return ok && status.code == 409 && (status.description == "Leadership Change" ||
	                                   include_shutdown && status.description == "Server Shutdown")
}

@(private) Pull_Recovery :: struct {
	active: bool,
	deadline: time.Tick,
	delay: time.Duration,
}

// Only a leader interruption opens recovery. A delivery or confirmed round
// end clears it. The first replacement can itself disappear for a full local
// timeout, so start the retry budget at its failure, not at the initial 409.
@(private)
pull_replacement :: proc(r: ^Pull_Recovery, err: Error, timeout, heartbeat: time.Duration) -> (retry: bool, delay: time.Duration) {
	if err == nil { r^ = {}; return false, 0 }
	if !r.active {
		r.active = pull_interrupted(err)
		return r.active || err == Error(Client_Error.No_Heartbeat), 0
	}
	if !pull_interrupted(err) && err != Error(nats.Error.No_Responders) && err != Error(Client_Error.No_Heartbeat) &&
	   !(heartbeat == 0 && err == Error(nats.Error.Timeout)) { return false, 0 }
	now := time.tick_now()
	if r.delay == 0 {
		r.deadline = time.tick_add(now, timeout)
		r.delay = 20 * time.Millisecond
	} else { r.delay = min(2 * r.delay, 250 * time.Millisecond) }
	remaining := time.tick_diff(now, r.deadline)
	if remaining <= r.delay { return false, 0 }
	delay = r.delay
	when ODIN_OS == .Linux {
		delay += clamp(time.diff(nbio.now(), time.now()), 1 - delay, max(time.Duration) - delay)
	}
	return true, delay
}
