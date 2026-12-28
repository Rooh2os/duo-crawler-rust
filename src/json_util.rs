use std::io::{self, Write};

/// Append a JSON string literal (including surrounding quotes) to `buf`.
/// Escapes quotes, backslashes, and control characters as required by RFC 8259;
/// valid UTF-8 bytes above 0x1f are passed through unchanged.
pub fn push_json_str(buf: &mut Vec<u8>, s: &str) {
    buf.push(b'"');
    push_json_escaped(buf, s);
    buf.push(b'"');
}

/// Append the escaped contents of a JSON string (without surrounding quotes).
pub fn push_json_escaped(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: Option<&[u8]> = match b {
            b'"' => Some(b"\\\""),
            b'\\' => Some(b"\\\\"),
            b'\n' => Some(b"\\n"),
            b'\r' => Some(b"\\r"),
            b'\t' => Some(b"\\t"),
            0x08 => Some(b"\\b"),
            0x0c => Some(b"\\f"),
            0x00..=0x1f => {
                if i > start {
                    buf.extend_from_slice(&bytes[start..i]);
                }
                buf.extend_from_slice(b"\\u00");
                const HEX: &[u8; 16] = b"0123456789abcdef";
                buf.push(HEX[(b >> 4) as usize]);
                buf.push(HEX[(b & 0x0f) as usize]);
                start = i + 1;
                continue;
            }
            _ => None,
        };
        if let Some(e) = esc {
            if i > start {
                buf.extend_from_slice(&bytes[start..i]);
            }
            buf.extend_from_slice(e);
            start = i + 1;
        }
    }
    if start < bytes.len() {
        buf.extend_from_slice(&bytes[start..]);
    }
}

/// Append a decimal unsigned integer without going through `core::fmt`.
pub fn push_u64(buf: &mut Vec<u8>, mut v: u64) {
    if v == 0 {
        buf.push(b'0');
        return;
    }
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    while v > 0 {
        i -= 1;
        tmp[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    buf.extend_from_slice(&tmp[i..]);
}

pub fn push_i64(buf: &mut Vec<u8>, v: i64) {
    if v < 0 {
        buf.push(b'-');
        if v == i64::MIN {
            buf.extend_from_slice(b"9223372036854775808");
        } else {
            push_u64(buf, (-v) as u64);
        }
    } else {
        push_u64(buf, v as u64);
    }
}

/// Write a JSON string literal (including surrounding quotes) to `out`.
pub fn write_json_quoted<W: Write + ?Sized>(out: &mut W, s: &str) -> io::Result<()> {
    let mut buf = Vec::with_capacity(s.len() + 2);
    push_json_str(&mut buf, s);
    out.write_all(&buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_quoted_matches_serde_escaping() {
        for s in ["plain", "a\"b\\c", "line\nbreak\ttab", "nul\0ctrl\x1f", "héllo 🦉"] {
            let mut buf = Vec::new();
            push_json_str(&mut buf, s);
            let ours = String::from_utf8(buf).unwrap();
            let expected = serde_json::to_string(s).unwrap();
            assert_eq!(ours, expected, "input={:?}", s);
        }
    }

    #[test]
    fn integers_format_correctly() {
        let cases: &[(i64, &str)] = &[
            (0, "0"),
            (7, "7"),
            (1234567890, "1234567890"),
            (-1, "-1"),
            (-987654321, "-987654321"),
            (i64::MIN, "-9223372036854775808"),
            (i64::MAX, "9223372036854775807"),
        ];
        for (v, expected) in cases {
            let mut buf = Vec::new();
            push_i64(&mut buf, *v);
            assert_eq!(String::from_utf8(buf).unwrap(), *expected);
        }
    }
}
