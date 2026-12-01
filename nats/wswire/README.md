Frame header and masking primitives copied from NRC (`websocket/frame.odin`
and `websocket/mask.odin`, commit `acd214ea`). See the accompanying MIT license.
The NATS client uses the header and masking functions, not the whole-frame
iterator: one broker frame can carry multiple NATS messages, so the client
feeds binary payloads to its parser as bytes arrive.
