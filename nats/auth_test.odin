package nats

import "core:encoding/base32"
import "core:testing"

@(test)
test_mldsa_seed_encoding :: proc(t: ^testing.T) {
	// Hold CONNECT in memory so rejection must come from the client, not the broker.
	c := Connection{sending = true, pending = make([dynamic]byte, 0, MAX_PENDING)}
	defer delete(c.pending)
	for header, i in ([3][4]byte{
		{0x95, 0x1f, 0x0d, 0x00}, // SUPQ2, ML-DSA-44
		{0x95, 0x1f, 0x0e, 0x00}, // SUPQ4, unknown parameter
		{0x95, 0x1f, 0x0d, 0x01}, // SUPQ2 with a reserved bit set
	}) {
		raw: [38]byte
		for value, j in header { raw[j] = value }
		crc := nkey_checksum(raw[:36])
		raw[36], raw[37] = byte(crc), byte(crc >> 8)
		encoded := base32.encode(raw[:])
		defer delete(encoded)
		seed: [61]byte
		copy(seed[:], encoded[:61])
		c.auth = NKey(string(seed[:]))
		if i == 0 {
			testing.expect_value(t, send_connect(&c, "nonce"), .None)
			clear(&c.pending)
			// Changing only the unused low bit preserves the decoded bytes and CRC.
			seed[60] = base32.ENC_TABLE[base32.DEC_TABLE[seed[60]] | 1]
		}
		testing.expect_value(t, send_connect(&c, "nonce"), .Authentication)
		testing.expect(t, len(c.pending) == 0)
	}
}
