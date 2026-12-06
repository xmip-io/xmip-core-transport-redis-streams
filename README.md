# xmip-core-transport-redis-streams

Redis Streams transport over the Redis serialization protocol, version 2 (RESP2): one entry is one Stream, the stream key and the entry id beside it. A Receive Location reads the entries after its cursor with `XRANGE`; a Send Location appends with `XADD`. `Session`, one client's worth of server over streams kept in memory, is the far end the tests and the System Tests stand up; no Location accepts clients itself. An entry is fields: the Stream travels as one of them, `body` unless `field` names another, and is read back from it. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Sending and receiving

A Send Location appends on a connection kept per server (`transport::Pool`), to the stream its `stream` setting names, on the server its address names: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), which `transport::destination::on_server` reads as that stream. A target naming another still wins — `invoices`, or `redis://host:6379/invoices`, read by `net::Target` in [xmip-core-library-net](https://github.com/xmip-io/xmip-core-library-net) (ADR-0064, amendment 2026-11-10).

A Receive Location reads on the same kept connection, after the transport's cursor, which starts after the `after` setting's id or at the stream's beginning.

## Acknowledgement

An entry is acknowledged after the runtime's whole receive cycle, not as it is read; `XRANGE` consumes nothing on the server.

- **Accepted** moves the cursor to the entry, and only from the entry it was read after, so the cursor advances contiguously (`transport::contiguous::Contiguous`).
- **Refused** moves it the same way, since a log has no place to reject an entry into and a refused entry is not read again.
- **Failed** leaves it, and the failed entry and those after it are read again: at least once, never a skip.

No consumer group is kept, so there is nothing to `XACK`: the acknowledgement is an in-memory step with no round trip, and a Location that starts again reads from its `after` again.

## Security

- **The wire.** In the clear on receive and on send.
- **What it presents.** Nothing: no `AUTH` is sent. A Location naming a secret is refused as its node starts.
- **Not spoken yet.** TLS (Transport Layer Security), and `AUTH` with a password or an access control list (ACL) user's (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme `redis`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration).

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `stream` | both | required | the stream key read, and appended to where a target names none |
| `field` | both | optional | the entry field carrying the Stream; `body` when left out |
| `after` | receive | optional | the entry id reading starts after; the beginning when left out |
| `timeout` | both | optional | how long a server stopping mid-reply is waited on |

## Not built yet

- Consumer groups (`XREADGROUP`, `XACK`, `XPENDING`), by which several nodes share one stream.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
