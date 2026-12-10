//! RESP2, the Redis serialization protocol: five types, each a type byte, a
//! line, and for bulk strings and arrays what the line said follows.

use std::io::{self, BufRead, Write};

use net::ceiling;
use transport::error::{Result, classify, protocol_error};

/// One RESP value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    /// `+text`
    Simple(String),
    /// `-text`
    Error(String),
    /// `:number`
    Integer(i64),
    /// `$length` and the bytes, or `$-1` for null.
    Bulk(Option<Vec<u8>>),
    /// `*count` and the elements, or `*-1` for null.
    Array(Option<Vec<Value>>),
}

impl Value {
    /// A bulk string from text.
    #[must_use]
    pub fn bulk(text: &str) -> Self {
        Value::Bulk(Some(text.as_bytes().to_vec()))
    }

    /// The bytes where this is a bulk string, or none.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bulk(Some(bytes)) => Some(bytes),
            _ => None,
        }
    }

    /// The text where this is a bulk or simple string, lossily.
    #[must_use]
    pub fn as_text(&self) -> Option<String> {
        match self {
            Value::Bulk(Some(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            Value::Simple(text) => Some(text.clone()),
            _ => None,
        }
    }

    /// The elements where this is an array, or none.
    #[must_use]
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(Some(elements)) => Some(elements),
            _ => None,
        }
    }
}

/// Write `value` to `writer` in one write and flush it: the one way a
/// session sends its reply, `what` saying which.
///
/// # Errors
/// Where the peer went away.
pub fn write(writer: &mut impl Write, value: &Value, what: &str) -> Result<()> {
    let mut out = Vec::new();
    sent(writer, encode(&mut out, value).map(|()| out), what)
}

/// Write the command `arguments` make, each a bulk string as clients send
/// them, in one write and flush it: the one way a client sends a command.
/// The arguments are written as they are borrowed, never copied into a
/// [`Value`] first.
///
/// # Errors
/// Where the peer went away.
pub fn command(writer: &mut impl Write, arguments: &[&[u8]]) -> Result<()> {
    let mut out = Vec::new();
    let encoded = write!(out, "*{}\r\n", arguments.len())
        .and_then(|()| {
            arguments
                .iter()
                .try_for_each(|argument| bulk(&mut out, argument))
        })
        .map(|()| out);
    sent(writer, encoded, "a command")
}

/// Put what was encoded on the wire and flush it, `what` saying what it is.
fn sent(writer: &mut impl Write, encoded: io::Result<Vec<u8>>, what: &str) -> Result<()> {
    encoded
        .and_then(|out| writer.write_all(&out))
        .map_err(|e| classify(&format!("writing {what}"), &e))?;
    writer
        .flush()
        .map_err(|e| classify(&format!("flushing {what}"), &e))
}

/// `value` as bytes on the wire, written to `out`.
fn encode(out: &mut impl Write, value: &Value) -> io::Result<()> {
    match value {
        Value::Simple(text) => write!(out, "+{text}\r\n"),
        Value::Error(text) => write!(out, "-{text}\r\n"),
        Value::Integer(n) => write!(out, ":{n}\r\n"),
        Value::Bulk(None) => out.write_all(b"$-1\r\n"),
        Value::Bulk(Some(bytes)) => bulk(out, bytes),
        Value::Array(None) => out.write_all(b"*-1\r\n"),
        Value::Array(Some(elements)) => {
            write!(out, "*{}\r\n", elements.len())?;
            elements.iter().try_for_each(|element| encode(out, element))
        }
    }
}

/// `bytes` as a bulk string: its length, the bytes, and the CRLF after.
fn bulk(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    write!(out, "${}\r\n", bytes.len())?;
    out.write_all(bytes)?;
    out.write_all(b"\r\n")
}

/// The deepest arrays are nested in one value before it is refused: a reply
/// Redis writes nests four deep at most (XREAD), and a peer sending
/// `*1` without end would otherwise recurse until the stack overflows.
pub const MAX_DEPTH: usize = 32;

/// Read one value, or `None` when the peer closed between values.
///
/// # Errors
/// A connection that closes mid-value, a line over `net::read::MAX_LINE` or
/// not UTF-8, a type byte RESP does not have, a length that is not a number,
/// a bulk length over `net::MAX_BODY`, or arrays nested deeper than
/// [`MAX_DEPTH`].
pub fn read(reader: &mut impl BufRead) -> Result<Option<Value>> {
    nested(reader, 0)
}

/// One value `depth` arrays down.
fn nested(reader: &mut impl BufRead, depth: usize) -> Result<Option<Value>> {
    let Some(line) = net::read::line(reader)? else {
        return Ok(None);
    };
    let Some(&kind) = line.as_bytes().first() else {
        return Err(protocol_error("a RESP line without its type byte"));
    };
    let text = line.get(1..).unwrap_or_default();
    let value = match kind {
        b'+' => Value::Simple(text.to_string()),
        b'-' => Value::Error(text.to_string()),
        b':' => Value::Integer(number(text)?),
        b'$' => match number(text)? {
            -1 => Value::Bulk(None),
            length if length >= 0 => {
                // A ceiling: a length past usize is past every ceiling, and
                // refused on the next line.
                let length = usize::try_from(length).unwrap_or(usize::MAX);
                ceiling::within(length, net::MAX_BODY, "Xmip reads in one bulk string")?;
                // Held as it arrives, never to the length claimed before it.
                let bytes = net::read::exact(reader, length, "a bulk string")?;
                let mut end = [0u8; 2];
                reader
                    .read_exact(&mut end)
                    .map_err(|e| classify("reading the CRLF after a bulk string", &e))?;
                if end != *b"\r\n" {
                    return Err(protocol_error("a bulk string not followed by CRLF"));
                }
                Value::Bulk(Some(bytes))
            }
            _ => return Err(protocol_error("a negative bulk length")),
        },
        b'*' => match number(text)? {
            -1 => Value::Array(None),
            count if count >= 0 => {
                // One array further down, refused at the deepest.
                let Some(deeper) = depth.checked_add(1).filter(|deeper| *deeper <= MAX_DEPTH)
                else {
                    return Err(protocol_error(format!(
                        "arrays nested deeper than the {MAX_DEPTH} Xmip reads"
                    )));
                };
                let mut elements = Vec::new();
                for _ in 0..count {
                    let element = nested(reader, deeper)?
                        .ok_or_else(|| protocol_error("the peer closed inside an array"))?;
                    elements.push(element);
                }
                Value::Array(Some(elements))
            }
            _ => return Err(protocol_error("a negative array length")),
        },
        other => {
            return Err(protocol_error(format!(
                "{:?} is not a RESP type byte",
                char::from(other)
            )));
        }
    };
    Ok(Some(value))
}

fn number(text: &str) -> Result<i64> {
    text.parse()
        .map_err(|e| protocol_error(format!("{text:?} is not a number: {e}")))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    fn round_trip(value: &Value) {
        let mut bytes = Vec::new();
        write(&mut bytes, value, "a value").expect("written");
        let back = read(&mut bytes.as_slice()).expect("read").expect("one");
        assert_eq!(&back, value);
    }

    #[test]
    fn every_type_round_trips() {
        round_trip(&Value::Simple("OK".into()));
        round_trip(&Value::Error("ERR unknown".into()));
        round_trip(&Value::Integer(-42));
        round_trip(&Value::Bulk(None));
        round_trip(&Value::bulk(""));
        round_trip(&Value::Bulk(Some(b"bin\r\nary\0".to_vec())));
        round_trip(&Value::Array(None));
        round_trip(&Value::Array(Some(vec![
            Value::bulk("1-0"),
            Value::Array(Some(vec![Value::bulk("body"), Value::Integer(1)])),
        ])));
    }

    #[test]
    fn a_command_is_written_as_an_array_of_bulk_strings() {
        let mut bytes = Vec::new();
        command(&mut bytes, &[b"XADD", b"orders", b"*", b"body", b"x"]).expect("written");
        assert_eq!(
            bytes,
            b"*5\r\n$4\r\nXADD\r\n$6\r\norders\r\n$1\r\n*\r\n$4\r\nbody\r\n$1\r\nx\r\n"
        );
        let back = read(&mut bytes.as_slice()).expect("read").expect("one");
        let elements = back.as_array().expect("an array");
        assert_eq!(
            elements.first().and_then(Value::as_text).as_deref(),
            Some("XADD")
        );
        assert_eq!(elements.get(4).and_then(Value::as_bytes), Some(&b"x"[..]));
    }

    #[test]
    fn what_is_not_resp_is_refused() {
        assert_matches!(read(&mut &b""[..]), Ok(None));
        assert_matches!(read(&mut &b"?x\r\n"[..]), Err(_), "type byte");
        assert_matches!(read(&mut &b"$x\r\n"[..]), Err(_), "length");
        assert_matches!(read(&mut &b"$5\r\nab\r\n"[..]), Err(_), "short");
        assert_matches!(read(&mut &b"$-2\r\n"[..]), Err(_), "negative");
        assert_matches!(read(&mut &b"*2\r\n+a\r\n"[..]), Err(_), "closed in array");
        assert_matches!(read(&mut &b"\r\n"[..]), Err(_), "no type byte");
        assert_matches!(read(&mut &b"$2\r\nabXX"[..]), Err(_), "no CRLF");
        let deepest = [b"*1\r\n".repeat(MAX_DEPTH), b":1\r\n".to_vec()].concat();
        assert_matches!(read(&mut deepest.as_slice()), Ok(Some(_)), "at the limit");
        let endless = b"*1\r\n".repeat(100_000);
        let refused = read(&mut endless.as_slice()).expect_err("nested past the limit");
        assert!(
            refused.message.contains("nested deeper"),
            "{}",
            refused.message
        );
        let claimed = read(&mut &b"$9223372036854775807\r\n"[..]);
        assert!(claimed.expect_err("claimed").message.contains("over the"));
    }
}
