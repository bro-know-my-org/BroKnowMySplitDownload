use http::{Method, Request, Response, StatusCode, header::*};
use std::fmt::Write;

pub fn key<B>(req: &Request<B>) -> Option<String> {
    if req.method() != Method::GET || req.uri().query().is_some() {
        return None;
    }
    let mut key = req.uri().to_string();
    for (name, value) in req.headers() {
        let value = value.to_str().ok()?;
        match name.as_str() {
            "connection"
                if matches!(value.to_ascii_lowercase().as_str(), "close" | "keep-alive") =>
            {
                continue;
            }
            "accept-encoding" if value.eq_ignore_ascii_case("identity") => {}
            "host" | "accept" | "user-agent" => {}
            _ => return None,
        }
        // Preserve repeated fields and their boundaries, even for delimiter-like values.
        write!(key, "\n{name}:{}:{value}", value.len()).ok()?;
    }
    Some(key)
}

pub fn length<B>(res: &Response<B>) -> Option<u64> {
    let h = res.headers();
    if res.status() != StatusCode::OK || h.contains_key(CONTENT_RANGE) {
        return None;
    }
    cacheable(h)?;
    let mut lengths = h.get_all(CONTENT_LENGTH).iter();
    let raw = lengths.next()?.to_str().ok()?;
    if lengths.next().is_some() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse().ok().filter(|&len| len > 0)
}

pub fn cacheable(h: &http::HeaderMap) -> Option<()> {
    let excluded = [SET_COOKIE, TRANSFER_ENCODING, PRAGMA, TRAILER];
    if excluded.iter().any(|name| h.contains_key(name))
        || h.get_all(CONTENT_ENCODING)
            .iter()
            .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return None;
    }
    for value in h.get_all(VARY) {
        if value.to_str().ok()?.split(',').any(|v| v.trim() == "*") {
            return None;
        }
    }
    for value in h.get_all(CACHE_CONTROL) {
        for directive in value.to_str().ok()?.split(',') {
            let directive = directive.trim().to_ascii_lowercase();
            match directive.as_str() {
                "public" | "immutable" | "no-transform" => {}
                _ => {
                    let (name, seconds) = directive.split_once('=')?;
                    if !matches!(name.trim(), "max-age" | "s-maxage")
                        || seconds.trim().parse::<u64>().ok()? == 0
                    {
                        return None;
                    }
                }
            }
        }
    }
    let mut tags = h.get_all(ETAG).iter();
    let bytes = tags.next()?.as_bytes();
    let tag = bytes.strip_prefix(b"\"")?.strip_suffix(b"\"")?;
    if tags.next().is_some() || tag.iter().any(|&b| b < 0x21 || b == b'"' || b == 0x7f) {
        return None;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_scope() {
        let req = |uri| Request::get(uri).body(()).unwrap();
        let base = key(&req("/a")).unwrap();
        assert_ne!(key(&req("/b")).unwrap(), base);
        assert!(key(&req("/a?")).is_none());
        assert!(key(&Request::post("/a").body(()).unwrap()).is_none());
        for (name, value) in [(COOKIE, "id"), (ACCEPT_ENCODING, "gzip")] {
            assert!(key(&Request::get("/a").header(name, value).body(()).unwrap()).is_none());
        }
        for name in [HOST, ACCEPT, USER_AGENT, ACCEPT_ENCODING] {
            let mut r = req("/a");
            r.headers_mut()
                .insert(name, HeaderValue::from_static("identity"));
            assert_ne!(key(&r).unwrap(), base);
        }
    }

    #[test]
    fn response_scope() {
        let mut response = Response::new(());
        response
            .headers_mut()
            .insert(ETAG, "\"v1\"".parse().unwrap());
        response.headers_mut().insert(CONTENT_LENGTH, 10u64.into());
        assert_eq!(length(&response), Some(10));
        for (name, value) in [
            (SET_COOKIE, "id=1"),
            (VARY, "Accept, *"),
            (CONTENT_RANGE, "bytes 0-9/10"),
            (CONTENT_ENCODING, "gzip"),
            (CACHE_CONTROL, "Private"),
            (CACHE_CONTROL, "no-store"),
            (ETAG, "W/\"weak\""),
            (CONTENT_LENGTH, "0"),
        ] {
            let mut r = response.clone();
            r.headers_mut().insert(name, value.parse().unwrap());
            assert_eq!(length(&r), None, "{value}");
        }
    }
}
