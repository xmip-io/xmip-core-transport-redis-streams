#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(clippy::arithmetic_side_effects, clippy::indexing_slicing)
)]

//! Streams that arrive as Redis Stream entries. One entry is one Stream, the
//! stream key and the entry id kept beside it.
//!
//! A Redis Stream is an append-only log with ids that order it, on port
//! 6379: XADD appends, XRANGE and XREAD read on from an id, and the id a
//! Location last read is its cursor. A Receive Location reads the entries
//! after its cursor, which a read moves nothing of: an entry's
//! acknowledgement, after the runtime's receive cycle, moves the cursor to
//! it when accepted or refused for good — only from the entry before it,
//! so the cursor advances contiguously — and leaves it when the cycle
//! failed, so the failed entry and those after it are read again. A Send
//! Location appends. [`Session`] is one client's worth of server over
//! streams kept in memory, the far end a test stands up (ADR-0051); no
//! Location accepts clients through it.
//!
//! An entry is fields; this transport carries the Stream as one field,
//! `body` unless configured otherwise, and reads that field back. Consumer
//! groups — XREADGROUP, XACK, XPENDING — are how several nodes share one
//! stream and arrive with the routing capability's placement, problem 17.
//!
//! The origin URI carries what the server knew:
//! `redis://server/orders/1699999999999-0`.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`].

#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod resp;
#[cfg(feature = "default")]
pub mod session;

#[cfg(feature = "default")]
use std::net::TcpListener;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use client::{Client, Entry};
#[cfg(feature = "default")]
use net::Target;
#[cfg(feature = "default")]
pub use resp::Value;
#[cfg(feature = "default")]
pub use session::Session;
#[cfg(feature = "default")]
use transport::error::{Result, protocol_error};
#[cfg(feature = "default")]
use transport::listening::{Accepting, Listening};
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
#[cfg(feature = "default")]
use transport::{ArrivalIdentity, contiguous::Contiguous, destination, socket};
#[cfg(feature = "default")]
use transport::{Arrived, Configured, Directions, Pool, Taken, Transport};
#[cfg(feature = "default")]
use xcore::settings::{Read, Settings};

#[cfg(feature = "default")]
#[derive(Debug)]
pub struct RedisStreamsTransport {
    server: String,
    stream: String,
    field: String,
    batch: usize,
    /// The id the next receive reads after, which an entry's
    /// acknowledgement moves.
    cursor: Contiguous<String>,
    timeout: Option<Duration>,
    /// The connections a send appends on and a receive reads on, connected
    /// once per server and kept.
    clients: Pool<Client>,
}

#[cfg(feature = "default")]
impl Clone for RedisStreamsTransport {
    /// The same server, stream and field, and the cursor as it stands now
    /// — a copy reads on from where this one has got to, not from the
    /// beginning. The kept connections are shared.
    fn clone(&self) -> Self {
        Self {
            server: self.server.clone(),
            stream: self.stream.clone(),
            field: self.field.clone(),
            batch: self.batch,
            cursor: Contiguous::new(self.cursor()),
            timeout: self.timeout,
            clients: self.clients.clone(),
        }
    }
}

#[cfg(feature = "default")]
impl RedisStreamsTransport {
    /// Speak to the server at `server` about the stream `stream`, reading
    /// from its beginning.
    #[must_use]
    pub fn new(server: impl Into<String>, stream: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            stream: stream.into(),
            field: "body".to_string(),
            batch: 100,
            cursor: Contiguous::new("0-0".to_string()),
            timeout: None,
            clients: Pool::new(),
        }
    }

    /// Carry the Stream in this field rather than `body`.
    #[must_use]
    fn in_field(mut self, field: impl Into<String>) -> Self {
        self.field = field.into();
        self
    }

    /// Start reading after this id rather than from the beginning.
    #[must_use]
    pub fn after(self, id: impl Into<String>) -> Self {
        self.cursor.set(id.into());
        self
    }

    /// The id the next receive reads after.
    #[must_use]
    pub fn cursor(&self) -> String {
        self.cursor.at()
    }

    /// Connect to the server.
    ///
    /// # Errors
    /// Where the server could not be reached or does not speak RESP.
    pub fn connect(&self) -> Result<Client> {
        Client::connect(&self.server, self.timeout)
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.server)
    }

    /// Accept one client on an already-bound listener.
    ///
    /// # Errors
    /// Where the connection could not be accepted.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        Session::accept(listener, self.timeout)
    }

    /// Where a target names the server and stream itself —
    /// `redis://host:6379/orders` — or is a stream alone on this
    /// transport's server, or empty and this transport's stream
    /// (`transport::destination::on_server`).
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, &'a str) {
        let named = Target::under(Self::SCHEMES, target);
        destination::on_server(target, named, (&self.server, &self.stream))
    }
}

#[cfg(feature = "default")]
impl Transport for RedisStreamsTransport {
    fn name(&self) -> &'static str {
        "redis-streams"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered("a cursor moves only contiguously")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Polled("an XRANGE returns at once with what is after the cursor")
    }

    /// The entries after the cursor, read on the connection kept for the
    /// server. Nothing moves the cursor here, and XRANGE consumes nothing
    /// on the server: each entry's acknowledgement moves the cursor to it
    /// once the receive cycle accepted it or refused it for good — a log has
    /// no place to reject an entry into, and a refused one is not read
    /// again — and leaves it where the cycle failed, so the entry is read
    /// again.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        let after = self.cursor();
        let entries = self.clients.exchange(
            self.server.as_str(),
            || self.connect(),
            |client| client.read_after(&self.stream, &after, self.batch.min(most)),
        )?;
        let mut arrived = Vec::with_capacity(entries.len());
        let mut before = after;
        for entry in entries {
            let body = entry.field(&self.field).unwrap_or_default().to_vec();
            let origin = format!("redis://{}/{}/{}", self.server, self.stream, entry.id);
            let acknowledgement = self.cursor.advancing(before, entry.id.clone());
            arrived.push(Arrived::whole(origin, body, acknowledgement).detected());
            before = entry.id;
        }
        Ok(arrived)
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("one XADD carries the whole body as one field")
    }

    /// XADD on the connection kept for the server, connected on the first
    /// send to it.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        let (server, stream) = self.resolve(target);
        self.clients.exchange(
            server,
            || Client::connect(server, self.timeout),
            |client| client.add(stream, &[(&self.field, bytes)]).map(|_| ()),
        )
    }
}

#[cfg(feature = "default")]
impl Configured for RedisStreamsTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The stream setting: the address names only the server.
    fn own_target(_address: &str) -> &str {
        destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        let mut transport = Self::new(address, settings.text("stream"));
        if let Some(field) = settings.optional_text("field") {
            transport = transport.in_field(field);
        }
        if let Some(id) = settings.optional_text("after") {
            transport = transport.after(id);
        }
        Ok(transport)
    }
}

#[cfg(feature = "default")]
impl RedisStreamsTransport {
    /// Both ends on this machine: an ephemeral local port, the stream
    /// `probe`, the loopback timeout on every read.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

#[cfg(feature = "default")]
impl Accepting for RedisStreamsTransport {
    fn take_one(self, listener: &TcpListener) -> Result<Taken> {
        self.accept_one(listener)?
            .next_add()?
            .ok_or_else(|| protocol_error("the client closed without appending"))
    }
}

#[cfg(feature = "default")]
impl Loopback for RedisStreamsTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it and names no sender; the peer is the broker",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(self.clone(), self.bind()?)))
    }

    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        Self::new(address, &self.stream)
            .in_field(&self.field)
            .timing_out_after(LOOPBACK_TIMEOUT)
            .send(&self.stream, payload)
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use transport::payload::edge_payloads;
    use xcore::settings::Applies;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn redis_streams_declares_its_settings_and_reads_through_them() {
        use xcore::settings::Given;
        assert_eq!(
            RedisStreamsTransport::SETTINGS.problems(),
            Vec::<String>::new()
        );
        let given = [
            ("stream".to_string(), Given::Text("orders".to_string())),
            ("field".to_string(), Given::Text("payload".to_string())),
            ("after".to_string(), Given::Text("5-0".to_string())),
            ("timeout".to_string(), Given::Text("2s".to_string())),
        ];
        let built = RedisStreamsTransport::open("server:6379", Applies::Receive, &given)
            .expect("configured");
        assert_eq!(built.stream, "orders");
        assert_eq!(built.field, "payload");
        assert_eq!(built.cursor(), "5-0");
        assert_eq!(built.timeout, Some(secs(2)));
        let Err(refused) = RedisStreamsTransport::open("server:6379", Applies::Send, &given) else {
            panic!("a Send Location reads no cursor");
        };
        assert!(refused.message.contains("\"after\""), "{refused}");
    }

    #[test]
    fn a_send_location_appends_to_its_stream_and_a_target_naming_another_wins() {
        use xcore::settings::Given;
        let far_end = RedisStreamsTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("redis://{address}");
        let near = std::thread::spawn(move || {
            let given = [
                ("stream".to_string(), Given::Text("orders".to_string())),
                ("timeout".to_string(), Given::Text("2s".to_string())),
            ];
            let near = RedisStreamsTransport::open(&location, Applies::Send, &given)?;
            near.send(RedisStreamsTransport::own_target(&location), b"own")?;
            near.send("invoices", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let own = session.next_add().expect("own").expect("an entry");
        assert!(own.origin_uri.contains("/orders/"), "{}", own.origin_uri);
        let other = session.next_add().expect("other").expect("an entry");
        assert!(
            other.origin_uri.contains("/invoices/"),
            "{}",
            other.origin_uri
        );
        near.join().expect("thread").expect("appending");
    }

    #[test]
    fn the_loopback_appends_one_entry_and_takes_it() {
        let arrived = RedisStreamsTransport::loopback()
            .round(b"entry")
            .expect("round");
        assert_eq!(arrived.bytes, b"entry");
        assert!(arrived.origin_uri.starts_with("redis://127.0.0.1:"));
        assert!(arrived.origin_uri.ends_with("/probe/1-0"));
        let long = vec![0x2a; 100_000];
        assert_eq!(
            RedisStreamsTransport::loopback()
                .round(&long)
                .expect("long")
                .bytes,
            long
        );
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let transport = RedisStreamsTransport::loopback();
        assert_matches!(transport.ceiling(), None);
        for (name, bytes) in edge_payloads() {
            assert_matches!(transport.refuses(&bytes), None, "{name}");
            let arrived = transport
                .round(&bytes)
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(arrived.bytes, bytes, "{name}");
        }
    }

    #[test]
    fn a_producer_appends_to_a_session_and_a_consumer_reads_on_from_its_cursor() {
        let far_end = RedisStreamsTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let near = std::thread::spawn(move || {
            let near =
                RedisStreamsTransport::new(address.clone(), "orders").timing_out_after(secs(2));
            near.send("orders", b"first")?;
            near.send(&format!("redis://{address}/orders"), b"second\r\n\0")?;
            near.send("orders", b"third")?;
            let mut first = near.receive()?.into_iter();
            let one = first.next().expect("1-0").taken()?;
            let two = first.next().expect("2-0");
            assert!(two.defers());
            two.refused(transport::Refusal::Unacceptable)?;
            let refused = near.cursor();
            first.next().expect("3-0").failed()?;
            let failed = near.cursor();
            let again = transport::arrived::one_arrival(near.receive()?, "read again")?.taken()?;
            let cursors = [refused, failed, near.cursor()];
            let rest = near.receive()?;
            let read = (one, cursors, again);
            Ok::<_, transport::TransportError>((read, rest, near.clients.opened()))
        });
        // One server, so one connection for both sends and both receives.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let one = session.next_add().expect("first").expect("an entry");
        assert_eq!(one.bytes, b"first");
        assert!(one.origin_uri.ends_with("/orders/1-0"));
        let two = session.next_add().expect("second").expect("an entry");
        assert_eq!(two.bytes, b"second\r\n\0");
        assert!(two.origin_uri.ends_with("/orders/2-0"));
        let three = session.next_add().expect("third").expect("an entry");
        assert_matches!(session.next_add(), Ok(None), "serving the reads");
        let (read, rest, opened) = near.join().expect("thread").expect("round trip");
        let (first, cursors, again) = read;
        assert_eq!(first.bytes, one.bytes);
        assert_eq!(
            cursors,
            ["2-0", "2-0", "3-0"],
            "a refused 2-0 moves the cursor to it, a failed 3-0 leaves it"
        );
        assert_eq!(
            again.bytes, three.bytes,
            "only the failed entry is read again"
        );
        assert!(rest.is_empty(), "read on from the cursor");
        assert_eq!(opened, 1);
    }

    #[test]
    fn a_thousand_receives_connect_once_and_a_connection_the_server_closed_is_replaced() {
        const RECEIVES: usize = 1000;
        let far_end = RedisStreamsTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let receiving = RedisStreamsTransport::new(address, "orders").timing_out_after(secs(5));
        let (go, going) = std::sync::mpsc::channel();
        let receiver = std::thread::spawn(move || {
            for _ in 0..RECEIVES {
                assert!(receiving.receive()?.is_empty());
            }
            // An append on the same kept connection says the reads are done.
            receiving.send("orders", b"read")?;
            going.recv().expect("go");
            Ok::<_, transport::TransportError>((receiving.receive()?, receiving.clients.opened()))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let marker = session.next_add().expect("served").expect("the append");
        assert_eq!(marker.bytes, b"read");
        drop(session);
        go.send(()).expect("went");
        let mut again = far_end.accept_one(&listener).expect("a new connection");
        assert_matches!(again.next_add(), Ok(None), "served");
        let (arrived, opened) = receiver.join().expect("thread").expect("read");
        assert!(arrived.is_empty());
        assert_eq!(opened, 2);
    }

    #[test]
    fn entries_read_back_from_the_session_that_holds_them() {
        let far_end = RedisStreamsTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let near = std::thread::spawn(move || {
            let mut client = Client::connect(&address, Some(secs(2)))?;
            client.add("orders", &[("body", b"a"), ("kind", b"x")])?;
            client.add("orders", &[("body", b"b")])?;
            client.add("other", &[("body", b"c")])?;
            let all = client.read_after("orders", "0-0", 10)?;
            let after_first = client.read_after("orders", &all[0].id, 10)?;
            let one = client.read_after("orders", "0-0", 1)?;
            let xread = client.call(&[b"XREAD", b"COUNT", b"5", b"STREAMS", b"orders", b"1-0"])?;
            let length = client.call(&[b"XLEN", b"orders"])?;
            let unknown = client.call(&[b"FLUSHALL"]);
            Ok::<_, transport::TransportError>((all, after_first, one, xread, length, unknown))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        while session.next_add().expect("serving").is_some() {}
        let (all, after_first, one, xread, length, unknown) =
            near.join().expect("thread").expect("client");
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].field("body"), Some(&b"a"[..]));
        assert_eq!(all[0].field("kind"), Some(&b"x"[..]));
        assert_eq!(after_first.len(), 1);
        assert_eq!(after_first[0].field("body"), Some(&b"b"[..]));
        assert_eq!(one.len(), 1);
        assert_eq!(length, Value::Integer(2));
        let streams = xread.as_array().expect("streams");
        assert_eq!(streams.len(), 1);
        assert_eq!(
            streams[0].as_array().expect("pair")[0].as_text().as_deref(),
            Some("orders")
        );
        assert!(!unknown.expect_err("unknown").retryable);
        assert!(
            RedisStreamsTransport::new("127.0.0.1:0", "x")
                .claims()
                .is_none()
        );
    }
}
