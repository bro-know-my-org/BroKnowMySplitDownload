use crate::DecisionReason;
use http::{HeaderMap, HeaderValue, header::*};
use std::ops::Range;

fn single(headers: &HeaderMap, key: HeaderName) -> Option<&HeaderValue> {
    let mut values = headers.get_all(key).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value)
}

fn number(s: &str) -> Option<u64> {
    s.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| s.parse().ok())?
}

pub(crate) fn unsatisfied_size(headers: &HeaderMap) -> Option<u64> {
    let (unit, value) = single(headers, CONTENT_RANGE)?
        .to_str()
        .ok()?
        .split_once(' ')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    number(value.strip_prefix("*/")?)
}

enum Requested {
    From(u64, Option<u64>),
    Suffix(u64),
}

fn parse(headers: &HeaderMap) -> Option<Requested> {
    let (unit, spec) = single(headers, RANGE)?.to_str().ok()?.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (start, end) = spec.split_once('-')?;
    if start.is_empty() {
        return Some(Requested::Suffix(number(end)?));
    }
    let start = number(start)?;
    if end.is_empty() {
        return Some(Requested::From(start, None));
    }
    let end = number(end)?;
    (start <= end).then_some(Requested::From(start, Some(end)))
}

pub(crate) fn resolve(headers: &HeaderMap, size: u64) -> Option<Range<u64>> {
    if !headers.contains_key(RANGE) {
        return Some(0..size);
    }
    let range = match parse(headers)? {
        Requested::Suffix(n) => size.saturating_sub(n)..size,
        Requested::From(start, end) => start..end.map_or(size, |n| n.saturating_add(1).min(size)),
    };
    (!range.is_empty()).then_some(range)
}

// Return whether a valid HTTP qvalue is positive.
fn positive(q: &str) -> Option<bool> {
    let (whole, fraction) = q.split_once('.').unwrap_or((q, ""));
    if fraction.len() > 3 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match whole {
        "0" => Some(fraction.bytes().any(|b| b != b'0')),
        "1" if fraction.bytes().all(|b| b == b'0') => Some(true),
        _ => None,
    }
}

fn accepts_identity(headers: &HeaderMap) -> Option<bool> {
    let (mut identity, mut wildcard) = (None, None);
    for value in headers.get_all(ACCEPT_ENCODING) {
        for item in value.to_str().ok()?.split(',') {
            let mut parts = item.split(';');
            let coding = parts.next()?.trim();
            let allowed = match parts.next() {
                None => true,
                Some(weight) => {
                    let (name, q) = weight.trim().split_once('=')?;
                    if !name.eq_ignore_ascii_case("q") || parts.next().is_some() {
                        return None;
                    }
                    positive(q)?
                }
            };
            let slot = if coding.eq_ignore_ascii_case("identity") {
                &mut identity
            } else if coding == "*" {
                &mut wildcard
            } else {
                continue;
            };
            if slot.replace(allowed).is_some() {
                return None;
            }
        }
    }
    Some(identity.or(wildcard).unwrap_or(true))
}

pub(super) fn ineligible_reason(headers: &HeaderMap) -> Option<DecisionReason> {
    if [
        IF_MATCH,
        IF_NONE_MATCH,
        IF_MODIFIED_SINCE,
        IF_UNMODIFIED_SINCE,
        IF_RANGE,
    ]
    .iter()
    .any(|key| headers.contains_key(key))
    {
        Some(DecisionReason::RequestConditions)
    } else if headers.contains_key(RANGE) && parse(headers).is_none() {
        Some(DecisionReason::RequestRange)
    } else if accepts_identity(headers) != Some(true) {
        Some(DecisionReason::Encoding)
    } else {
        None
    }
}

pub(crate) fn payload_size(headers: &HeaderMap, expected: Range<u64>) -> Option<u64> {
    let (unit, spec) = single(headers, CONTENT_RANGE)?
        .to_str()
        .ok()?
        .split_once(' ')?;
    let (bounds, total) = spec.split_once('/')?;
    let (first, last) = bounds.split_once('-')?;
    let total = number(total)?;
    if !unit.eq_ignore_ascii_case("bytes")
        || expected.is_empty()
        || expected.end > total
        || number(first)? != expected.start
        || number(last)? != expected.end - 1
    {
        return None;
    }
    if headers.contains_key(CONTENT_LENGTH)
        && number(single(headers, CONTENT_LENGTH)?.to_str().ok()?)? != expected.end - expected.start
    {
        return None;
    }
    if headers.contains_key(CONTENT_ENCODING)
        && !single(headers, CONTENT_ENCODING)?
            .as_bytes()
            .eq_ignore_ascii_case(b"identity")
    {
        return None;
    }
    if headers.contains_key(CONTENT_TYPE) {
        let mime = single(headers, CONTENT_TYPE)?.to_str().ok()?;
        if mime
            .split_once('/')?
            .0
            .trim()
            .eq_ignore_ascii_case("multipart")
        {
            return None;
        }
    }
    Some(total)
}

pub(crate) fn validate(headers: &HeaderMap, expected: Range<u64>) -> Option<(u64, HeaderValue)> {
    Some((payload_size(headers, expected)?, validator(headers).ok()?))
}

pub(super) fn validator(headers: &HeaderMap) -> Result<HeaderValue, DecisionReason> {
    use DecisionReason::*;
    let tag = single(headers, ETAG).ok_or(if headers.contains_key(ETAG) {
        IncompatibleResponse
    } else {
        MissingValidator
    })?;
    let raw = tag.as_bytes();
    let opaque = raw.strip_prefix(b"W/").unwrap_or(raw);
    let valid = opaque
        .strip_prefix(b"\"")
        .and_then(|opaque| opaque.strip_suffix(b"\""))
        .is_some_and(|opaque| {
            opaque
                .iter()
                .all(|&b| b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80)
        });
    if !valid {
        Err(IncompatibleResponse)
    } else if raw.starts_with(b"W/") {
        Err(WeakValidator)
    } else {
        Ok(tag.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_half_open_intervals() {
        let mut h = HeaderMap::new();
        assert_eq!(resolve(&h, 10), Some(0..10));
        for (spec, expected) in [
            ("bytes=0-0", Some(0..1)),
            ("bytes=5-", Some(5..10)),
            ("Bytes=-3", Some(7..10)),
            ("bytes=-20", Some(0..10)),
            ("bytes=2-18446744073709551615", Some(2..10)),
            ("bytes=10-", None),
            ("bytes=-0", None),
        ] {
            h.insert(RANGE, spec.parse().unwrap());
            assert_eq!(resolve(&h, 10), expected);
            assert_eq!(resolve(&h, 0), None);
        }
    }

    #[test]
    fn rejects_ambiguous_or_conditional_requests() {
        let mut h = HeaderMap::new();
        for spec in [
            "bytes=1-0",
            "bytes=1-2,4-5",
            "bytes=+1-",
            "items=1-",
            "bytes=-",
        ] {
            h.insert(RANGE, spec.parse().unwrap());
            assert_eq!(ineligible_reason(&h), Some(DecisionReason::RequestRange));
        }
        h.insert(RANGE, "bytes=1-".parse().unwrap());
        assert_eq!(ineligible_reason(&h), None);
        h.append(RANGE, "bytes=3-".parse().unwrap());
        assert_eq!(ineligible_reason(&h), Some(DecisionReason::RequestRange));
        h.remove(RANGE);
        h.insert(IF_RANGE, "\"v\"".parse().unwrap());
        assert_eq!(
            ineligible_reason(&h),
            Some(DecisionReason::RequestConditions)
        );
    }

    #[test]
    fn identity_overrides_wildcard() {
        let mut h = HeaderMap::new();
        for (value, ok) in [
            ("gzip", true),
            ("gzip, *;q=0", false),
            ("IDENTITY; q=0.000", false),
            ("*;q=0, identity;q=0.001", true),
            ("identity;q=2", false),
        ] {
            h.insert(ACCEPT_ENCODING, value.parse().unwrap());
            assert_eq!(ineligible_reason(&h).is_none(), ok);
        }
    }

    #[test]
    fn validates_partial_response() {
        let mut h = HeaderMap::new();
        h.insert(CONTENT_RANGE, "bytes 2-4/5".parse().unwrap());
        h.insert(ETAG, "\"v\"".parse().unwrap());
        assert_eq!(validate(&h, 2..5), Some((5, h[ETAG].clone())));
        assert!(validate(&h, 1..5).is_none());
        for (key, value) in [
            (CONTENT_RANGE, "bytes 2-4/*"),
            (CONTENT_RANGE, "bytes 2-4/4"),
            (CONTENT_LENGTH, "4"),
            (CONTENT_ENCODING, "gzip"),
            (CONTENT_TYPE, "Multipart/byteranges; boundary=x"),
            (ETAG, "W/\"v\""),
            (ETAG, "\"a\", \"b\""),
        ] {
            let mut bad = h.clone();
            bad.insert(key, value.parse().unwrap());
            assert!(validate(&bad, 2..5).is_none());
        }
        h.append(ETAG, "\"v\"".parse().unwrap());
        assert!(validate(&h, 2..5).is_none());
    }
}
