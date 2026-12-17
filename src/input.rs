//! Decode once, checking object keys before a JSON map can overwrite them.
use serde::de::{Deserialize, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::{borrow::Cow, fmt};

/// serde_json can dispatch an overflowing integer (and -0) to visit_f64.
/// Check CDC integer tokens before that lossy conversion. Leave JSON syntax,
/// duplicate keys and floating-point parsing to the normal decoder.
pub fn parse_events(bytes: &[u8]) -> serde_json::Result<Value> {
    let mut input = Cow::Borrowed(bytes);
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    match bytes[i] {
                        b'"' => {
                            i += 1;
                            break;
                        }
                        b'\\' => i += 2,
                        _ => i += 1,
                    }
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                i += 1;
                while matches!(bytes.get(i), Some(b'0'..=b'9')) {
                    i += 1;
                }
                if matches!(bytes.get(i), Some(b'.' | b'e' | b'E')) {
                    while matches!(
                        bytes.get(i),
                        Some(b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                    ) {
                        i += 1;
                    }
                    continue;
                }
                let token = &bytes[start..i];
                if token == b"-0" {
                    // Preserve byte offsets and the integer type for keys.
                    input.to_mut()[start] = b' ';
                } else if token.len() >= 19 {
                    let limit: &[u8] = if token[0] == b'-' {
                        b"-9223372036854775808"
                    } else {
                        b"9223372036854775807"
                    };
                    if token.len() > limit.len() || (token.len() == limit.len() && token > limit) {
                        return Err(serde_json::Error::custom(
                            "CDC integer outside signed 64-bit range",
                        ));
                    }
                }
            }
            _ => i += 1,
        }
    }
    parse(&input)
}

pub fn parse(bytes: &[u8]) -> serde_json::Result<Value> {
    serde_json::from_slice::<Unique>(bytes).map(|v| v.0)
}

struct Unique(Value);
struct Decoder;

impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Decoder).map(Unique)
    }
}

impl<'de> Visitor<'de> for Decoder {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON with unique object keys")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if out.contains_key(&key) {
                return Err(A::Error::custom("duplicate JSON field"));
            }
            out.insert(key, map.next_value::<Unique>()?.0);
        }
        Ok(Value::Object(out))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut out = Vec::new();
        while let Some(item) = seq.next_element::<Unique>()? {
            out.push(item.0);
        }
        Ok(Value::Array(out))
    }
    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(v.into())
    }
    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(v.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cdc_integer_tokens_are_exact_or_rejected() {
        let values = parse_events(br#"[-9223372036854775808,9223372036854775807,-0,9007199254740993,-0.0,1e-20,"\"18446744073709551616\\"]"#).unwrap();
        assert_eq!(values[0].as_i64(), Some(i64::MIN));
        assert_eq!(values[1].as_i64(), Some(i64::MAX));
        assert_eq!(values[2].as_i64(), Some(0));
        assert_eq!(values[3].as_i64(), Some(9007199254740993));
        assert!(values[4].is_f64() && values[5].is_f64());
        assert_eq!(values[6], "\"18446744073709551616\\");
        for token in [
            "-9223372036854775809",
            "9223372036854775808",
            "18446744073709551615",
            "18446744073709551616",
            "-9999999999999999999999999",
        ] {
            let body = format!(r#"[{{"x":"\\\"","y":{token}}}]"#);
            assert!(
                parse_events(body.as_bytes())
                    .unwrap_err()
                    .to_string()
                    .contains("64-bit range")
            );
        }
        for invalid in ["[-00]", "[1-0]", "[--0]", "[-0,-0,]", "[\"\\"] {
            assert!(parse_events(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn rejects_duplicates_at_every_depth_including_escaped_names() {
        for body in [
            r#"{"op":"u","op":"d"}"#,
            r#"[{"payload":{"source":{"db":"a","db":"b"}}}]"#,
            r#"{"after":{"id":1,"\u0069d":2}}"#,
            r#"null null"#,
        ] {
            assert!(parse(body.as_bytes()).is_err(), "{body}");
        }
        let body = br#"[{"id":9223372036854775807,"x":[null,true,-1,1.5,"\u2603"]},{"id":1}]"#;
        assert_eq!(
            parse(body).unwrap(),
            serde_json::from_slice::<Value>(body).unwrap()
        );
    }
}
