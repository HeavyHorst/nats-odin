package jetstream

import "core:testing"

@(test)
test_message_metadata_numeric_boundaries :: proc(t: ^testing.T) {
	meta, ok := message_metadata({reply = "$JS.ACK.HUB.ACC.S.C.7.18446744073709551615.19.1767225600000000000.23"})
	testing.expect(t, ok && meta.domain == "HUB" && meta.stream == "S" && meta.consumer == "C" &&
		meta.deliveries == 7 && meta.revision == max(u64) && meta.sequence == 19 &&
		meta.timestamp == 1767225600000000000 && meta.pending == 23)
	for invalid in ([]string{
		"$JS.ACK.S.C.1.18446744073709551616.2.3.4",
		"$JS.ACK.HUB.ACC.S.C.18446744073709551616.1.2.3.4",
		"$JS.ACK.S.C.1.-1.2.3.4", "$JS.ACK.S.C.1.1.2.3.",
	}) {
		_, accepted := message_metadata({reply = invalid})
		testing.expectf(t, !accepted, "invalid ACK subject accepted: %s", invalid)
	}
	meta, ok = message_metadata({reply = "$JS.ACK._.ACC.S.C.1.2.3.4.0.extra"})
	testing.expect(t, ok && meta.domain == "" && meta.revision == 2 && meta.pending == 0)
}

@(test)
test_pull_pinned_header_size :: proc(t: ^testing.T) {
	added_line :: "Nats-Pin-Id: broker\r\n"
	no_stored_headers :: "NATS/1.0\r\n" + added_line + "\r\n"
	pin, added := pull_pin_header({headers = no_stored_headers})
	testing.expect(t, pin == "broker" && added == len(no_stored_headers))
	pin, added = pull_pin_header({headers = "NATS/1.0\r\nNats-Pin-Id: stored\r\nX: y\r\n" + added_line + "\r\n"})
	testing.expect(t, pin == "broker" && added == len(added_line))
}
