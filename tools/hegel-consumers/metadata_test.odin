package consumer_properties

import js "../../jetstream"
import "core:fmt"
import "core:testing"
import hgl "nrc:hegel"

@(test)
metadata_ack_tokens :: proc(t: ^testing.T) {
	result, err := hgl.run(metadata_tokens, nil, {test_cases = 1_000, seed = 470, disable_database = true})
	testing.expectf(t, err == nil && result.passed && result.executed_test_cases >= 1_000,
		"Hegel metadata: err=%v result=%v", err, result)
}

metadata_tokens :: proc(tc: ^hgl.Test_Case, _: rawptr) -> hgl.Body_Result {
	values: [5]u64
	for &value in values {
		n, err := hgl.draw_i64(tc, 0, max(i64))
		if err == .Stop_Test { return hgl.abort() }
		if err != nil { return hgl.interesting("draw numeric token") }
		high, high_err := hgl.draw_bool(tc)
		if high_err == .Stop_Test { return hgl.abort() }
		if high_err != nil { return hgl.interesting("draw high bit") }
		value = u64(n)
		if high { value |= 1 << 63 }
	}
	modern, err := hgl.draw_bool(tc)
	if err == .Stop_Test { return hgl.abort() }
	if err != nil { return hgl.interesting("draw ACK version") }
	buf: [256]byte
	prefix := "$JS.ACK.HUB.ACC." if modern else "$JS.ACK."
	wire := fmt.bprintf(buf[:], "%sSTREAM.CONSUMER.%d.%d.%d.%d.%d", prefix,
		values[0], values[1], values[2], values[3], values[4])
	meta, ok := js.message_metadata({reply = wire})
	if !ok || meta.stream != "STREAM" || meta.consumer != "CONSUMER" ||
	   meta.deliveries != values[0] || meta.revision != values[1] || meta.sequence != values[2] ||
	   meta.timestamp != values[3] || meta.pending != values[4] || meta.domain != ("HUB" if modern else "") {
		return hgl.interesting("ACK fields were swapped, truncated or misparsed")
	}
	// A wrapping decimal parse would accept max(u64)+1 as zero. Reject it
	// irrespective of the generated values in the other sequence positions.
	bad := fmt.bprintf(buf[:], "%sSTREAM.CONSUMER.%d.18446744073709551616.%d.%d.%d", prefix,
		values[0], values[2], values[3], values[4])
	if _, accepted := js.message_metadata({reply = bad}); accepted { return hgl.interesting("overflow accepted") }
	bad = fmt.bprintf(buf[:], "%sSTREAM.CONSUMER.%d.-1.%d.%d.%d", prefix,
		values[0], values[2], values[3], values[4])
	if _, accepted := js.message_metadata({reply = bad}); accepted { return hgl.interesting("negative sequence accepted") }
	return hgl.valid()
}
