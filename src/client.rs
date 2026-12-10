//! The client's side of one connection: XADD, XRANGE and XREAD, which is
//! everything a Location needs to append and to read on from a cursor.

use std::borrow::Cow;
use std::io::BufReader;
use std::iter;
use std::net::TcpStream;
use std::time::Duration;

use transport::error::{Result, TransportError, protocol_error};
use transport::pool::{Pooled, alive};
use transport::socket;

use crate::resp::{Value, command, read};

/// One entry as the server returns it: its id and its field-value pairs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub id: String,
    pub fields: Vec<(String, Vec<u8>)>,
}

impl Entry {
    /// The value of `field`, or none.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&[u8]> {
        self.fields
            .iter()
            .find(|(f, _)| f == name)
            .map(|(_, v)| v.as_slice())
    }
}

/// One connection to a server, kept between commands while the server
/// keeps it open.
#[derive(Debug)]
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    /// Connect to `server` and check it answers PING.
    ///
    /// # Errors
    /// Where the server could not be reached or did not answer PONG.
    pub fn connect(server: &str, timeout: Option<Duration>) -> Result<Self> {
        let stream = socket::connect_tcp(server, timeout)?;
        let (reader, writer) = socket::split(stream)?;
        let mut client = Self { reader, writer };
        match client.call(&[b"PING"])? {
            Value::Simple(text) if text.eq_ignore_ascii_case("PONG") => Ok(client),
            other => Err(protocol_error(format!("PING answered {other:?}"))),
        }
    }

    /// Send one command and take its reply, an error reply as an error.
    ///
    /// # Errors
    /// Where the connection broke, or the server answered `-ERR`.
    pub fn call(&mut self, arguments: &[&[u8]]) -> Result<Value> {
        command(&mut self.writer, arguments)?;
        match read(&mut self.reader)? {
            Some(Value::Error(text)) => Err(TransportError::permanent(format!(
                "the server answered {text}"
            ))),
            Some(value) => Ok(value),
            None => Err(protocol_error("the server closed before answering")),
        }
    }

    /// Append `fields` to `stream`; the id the server assigned.
    ///
    /// # Errors
    /// Where the server refused or went away.
    pub fn add(&mut self, stream: &str, fields: &[(&str, &[u8])]) -> Result<String> {
        let mut arguments: Vec<&[u8]> = vec![b"XADD", stream.as_bytes(), b"*"];
        for (name, value) in fields {
            arguments.push(name.as_bytes());
            arguments.push(value);
        }
        self.call(&arguments)?
            .as_text()
            .ok_or_else(|| protocol_error("XADD did not answer with an id"))
    }

    /// The entries of `stream` after `after`, `0-0` for all, at most `count`.
    ///
    /// # Errors
    /// Where the server refused or answered a shape that is not entries.
    pub fn read_after(&mut self, stream: &str, after: &str, count: usize) -> Result<Vec<Entry>> {
        let start = if after == "0-0" {
            Cow::Borrowed("-")
        } else {
            Cow::Owned(format!("({after}"))
        };
        let count = count.to_string();
        let reply = self.call(&[
            b"XRANGE",
            stream.as_bytes(),
            start.as_bytes(),
            b"+",
            b"COUNT",
            count.as_bytes(),
        ])?;
        entries(reply)
    }
}

impl Pooled for Client {
    /// While the server has not closed the connection.
    fn usable(&mut self) -> bool {
        alive(&self.writer)
    }
}

/// An XRANGE reply as entries, each value moved out of the reply rather
/// than copied.
fn entries(reply: Value) -> Result<Vec<Entry>> {
    let shape = || protocol_error("a reply that is not a list of entries");
    let Value::Array(Some(entries)) = reply else {
        return Err(shape());
    };
    entries
        .into_iter()
        .map(|entry| {
            let Value::Array(Some(parts)) = entry else {
                return Err(shape());
            };
            let mut parts = parts.into_iter();
            let id = parts.next().as_ref().and_then(Value::as_text);
            let (Some(id), Some(Value::Array(Some(pairs)))) = (id, parts.next()) else {
                return Err(shape());
            };
            let mut pairs = pairs.into_iter();
            let fields = iter::from_fn(|| {
                let name = pairs.next()?;
                Some(match (name.as_text(), pairs.next()) {
                    (Some(name), Some(Value::Bulk(Some(value)))) => Ok((name, value)),
                    _ => Err(shape()),
                })
            })
            .collect::<Result<Vec<_>>>()?;
            Ok(Entry { id, fields })
        })
        .collect()
}
