use bytes::{Buf, BytesMut};
use std::io;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RespError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
    #[error("Incomplete message")]
    Incomplete,
    #[error("Invalid protocol: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<RespValue>>),
}

impl RespValue {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            RespValue::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            RespValue::Error(e) => format!("-{}\r\n", e).into_bytes(),
            RespValue::Integer(i) => format!(":{}\r\n", i).into_bytes(),
            RespValue::BulkString(None) => b"$-1\r\n".to_vec(),
            RespValue::BulkString(Some(data)) => {
                let mut result = format!("${}\r\n", data.len()).into_bytes();
                result.extend_from_slice(data);
                result.extend_from_slice(b"\r\n");
                result
            }
            RespValue::Array(None) => b"*-1\r\n".to_vec(),
            RespValue::Array(Some(values)) => {
                let mut result = format!("*{}\r\n", values.len()).into_bytes();
                for value in values {
                    result.extend(value.encode());
                }
                result
            }
        }
    }

    pub fn parse(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
        if buf.is_empty() {
            return Ok(None);
        }

        let first_byte = buf[0];
        match first_byte {
            b'+' => parse_simple_string(buf),
            b'-' => parse_error(buf),
            b':' => parse_integer(buf),
            b'$' => parse_bulk_string(buf),
            b'*' => parse_array(buf),
            _ => Err(RespError::Invalid(format!(
                "Unknown type prefix: {}",
                first_byte as char
            ))),
        }
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

fn parse_simple_string(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    if let Some(pos) = find_crlf(buf) {
        let full_data = buf.split_to(pos + 2);
        let data = &full_data[1..pos]; // Skip '+' prefix
        Ok(Some(RespValue::SimpleString(
            String::from_utf8_lossy(data).to_string(),
        )))
    } else {
        Ok(None)
    }
}

fn parse_error(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    if let Some(pos) = find_crlf(buf) {
        let full_data = buf.split_to(pos + 2);
        let data = &full_data[1..pos]; // Skip '-' prefix
        Ok(Some(RespValue::Error(
            String::from_utf8_lossy(data).to_string(),
        )))
    } else {
        Ok(None)
    }
}

fn parse_integer(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    if let Some(pos) = find_crlf(buf) {
        let full_data = buf.split_to(pos + 2);
        let data = &full_data[1..pos]; // Skip ':' prefix
        let num_str = String::from_utf8_lossy(data);
        match num_str.parse::<i64>() {
            Ok(num) => Ok(Some(RespValue::Integer(num))),
            Err(_) => Err(RespError::Invalid(format!("Invalid integer: {}", num_str))),
        }
    } else {
        Ok(None)
    }
}

fn parse_bulk_string(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    if let Some(pos) = find_crlf(buf) {
        let len_str = String::from_utf8_lossy(&buf[1..pos]);
        match len_str.parse::<i64>() {
            Ok(-1) => {
                buf.advance(pos + 2);
                Ok(Some(RespValue::BulkString(None)))
            }
            Ok(len) if len >= 0 => {
                let len = len as usize;
                let total_len = pos + 2 + len + 2; // $len\r\n<data>\r\n
                if buf.len() < total_len {
                    return Ok(None);
                }
                buf.advance(pos + 2); // Skip $len\r\n
                let data = buf.split_to(len).to_vec();
                buf.advance(2); // Skip trailing \r\n
                Ok(Some(RespValue::BulkString(Some(data))))
            }
            _ => Err(RespError::Invalid(format!("Invalid bulk string length: {}", len_str))),
        }
    } else {
        Ok(None)
    }
}

fn parse_array(buf: &mut BytesMut) -> Result<Option<RespValue>, RespError> {
    let orig_buf = buf.clone();
    
    if let Some(pos) = find_crlf(buf) {
        let len_str = String::from_utf8_lossy(&buf[1..pos]);
        match len_str.parse::<i64>() {
            Ok(-1) => {
                buf.advance(pos + 2);
                Ok(Some(RespValue::Array(None)))
            }
            Ok(len) if len >= 0 => {
                buf.advance(pos + 2); // Skip *len\r\n
                let len = len as usize;
                let mut values = Vec::with_capacity(len);
                
                for _ in 0..len {
                    match RespValue::parse(buf)? {
                        Some(value) => values.push(value),
                        None => {
                            // Not enough data, restore original buffer
                            *buf = orig_buf;
                            return Ok(None);
                        }
                    }
                }
                Ok(Some(RespValue::Array(Some(values))))
            }
            _ => Err(RespError::Invalid(format!("Invalid array length: {}", len_str))),
        }
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_string_parsing() {
        let mut buf = BytesMut::from("+OK\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::SimpleString("OK".to_string())));
        assert!(buf.is_empty());
    }

    #[test]
    fn test_error_parsing() {
        let mut buf = BytesMut::from("-ERR unknown command\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Error("ERR unknown command".to_string())));
    }

    #[test]
    fn test_integer_parsing() {
        let mut buf = BytesMut::from(":1000\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Integer(1000)));

        let mut buf = BytesMut::from(":-1\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Integer(-1)));
    }

    #[test]
    fn test_bulk_string_parsing() {
        let mut buf = BytesMut::from("$6\r\nfoobar\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::BulkString(Some(b"foobar".to_vec()))));

        let mut buf = BytesMut::from("$-1\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::BulkString(None)));
    }

    #[test]
    fn test_array_parsing() {
        let mut buf = BytesMut::from("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(
            result,
            Some(RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"foo".to_vec())),
                RespValue::BulkString(Some(b"bar".to_vec())),
            ])))
        );

        let mut buf = BytesMut::from("*-1\r\n");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, Some(RespValue::Array(None)));
    }

    #[test]
    fn test_incomplete_parsing() {
        let mut buf = BytesMut::from("+OK");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, None);
        assert_eq!(buf.as_ref(), b"+OK");

        let mut buf = BytesMut::from("$6\r\nfoo");
        let result = RespValue::parse(&mut buf).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_encoding() {
        let value = RespValue::SimpleString("OK".to_string());
        assert_eq!(value.encode(), b"+OK\r\n");

        let value = RespValue::Error("ERR".to_string());
        assert_eq!(value.encode(), b"-ERR\r\n");

        let value = RespValue::Integer(42);
        assert_eq!(value.encode(), b":42\r\n");

        let value = RespValue::BulkString(Some(b"hello".to_vec()));
        assert_eq!(value.encode(), b"$5\r\nhello\r\n");

        let value = RespValue::BulkString(None);
        assert_eq!(value.encode(), b"$-1\r\n");

        let value = RespValue::Array(Some(vec![
            RespValue::BulkString(Some(b"GET".to_vec())),
            RespValue::BulkString(Some(b"key".to_vec())),
        ]));
        assert_eq!(value.encode(), b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
    }
}