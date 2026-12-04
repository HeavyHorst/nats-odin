# nats-odin

A native [NATS](https://nats.io/) client for Odin with no Go runtime dependency.
Core NATS connections use your `core:nbio` event loop, not a dedicated network thread.

## Quick start

You need Odin, `nats-server`, and the OpenSSL and zlib libraries. From the
repository root, run the smoke test. It starts its own local broker:

```sh
bash tools/verify.sh test
```

To use the client in your own code, start with the
[publish/subscribe example](docs/core.md#quick-start).

## Documentation

| Guide | Covers |
| --- | --- |
| [Core NATS](docs/core.md) | Pub/sub, request/reply, TCP/TLS, WebSockets, and reconnect |
| [JetStream](docs/jetstream.md) | Stream management, confirmed publishes, pull, push, and ordered consumers |
| [Key/Value](docs/kv.md) | Revisioned writes, listing, history, watch, and Go compatibility |
| [Object Store](docs/object-store.md) | Buffered and streaming transfers, links, watch, and bucket management |
| [Testing and benchmarks](docs/testing.md) | Broker suites, Go interoperability, property tests, and benchmarks |

The NATS service framework (Micro) is out of scope.

## License

[MIT](LICENSE).
