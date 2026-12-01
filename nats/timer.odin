package nats

import "core:nbio"
import "core:time"

@(private)
timer_delay :: proc(duration: time.Duration) -> time.Duration {
	if duration <= 0 { return duration }
	when ODIN_OS == .Linux {
		// This nbio backend constructs absolute timers using the last tick's wall time.
		// Offset that base so callers need not tick immediately before submitting work.
		cached := nbio.now()
		age := time.diff(cached, time.now())
		return clamp(age, 1 - duration, max(time.Duration) - duration) + duration
	} else {
		return duration
	}
}
