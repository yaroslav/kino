//! What a request head must hold to reach a worker (RFC 9112 3.2, RFC 9110 7.2): one valid Host,
//! which HTTP/1.1 may not leave out, and a request-target in a form its method allows. hyper's
//! intake answers the rest with a 400; the inline subset hands them back to hyper for it. With
//! userinfo refused, the env's host cache keys one spelling of a host to one name and port,
//! whether it came as a Host header or as an authority.

use http::uri::PathAndQuery;
use http::{HeaderMap, Method, Uri, Version};

use crate::response::{close_connection, plain_response, HyperResponse};

/// Whether a request may reach a worker:
/// - an HTTP/1.1 request carries a Host, and no request carries two;
/// - a Host is empty or a valid_host, and a target's authority (h2's :authority too) a
///   valid_host;
/// - over HTTP/1, authority-form is CONNECT's alone, asterisk-form OPTIONS's alone, and
///   absolute-form names http or https;
/// - the path has no raw `{`, `}` or `\`, and the target no byte past ASCII. A raw `[ ] | ^ "`
///   in the path stays, and the query is held to ASCII alone (browsers send `a[]=1` raw).
pub fn acceptable(version: Version, method: &Method, uri: &Uri, headers: &HeaderMap) -> bool {
    let mut hosts = headers.get_all(http::header::HOST).iter();
    let host = match (hosts.next(), hosts.next()) {
        (None, _) => version != Version::HTTP_11,
        (Some(host), None) => host.is_empty() || valid_host(host.as_bytes()),
        (Some(_), Some(_)) => false,
    };
    let authority = uri.authority().map(|a| a.as_str().as_bytes());
    let target = uri.path_and_query().map_or("", PathAndQuery::as_str);
    host && authority.is_none_or(valid_host)
        && (version >= Version::HTTP_2 || form_fits(method, uri))
        && !uri.path().bytes().any(|b| matches!(b, b'{' | b'}' | b'\\'))
        && target.is_ascii()
}

/// The 400 for a head that is not acceptable, as Kino cans its answers. Over HTTP/1 the
/// connection closes after it; an h2 stream ends alone.
pub fn bad_request(version: Version) -> HyperResponse {
    let mut response = plain_response(400, "Bad Request\n");
    if version < Version::HTTP_2 {
        close_connection(&mut response);
    }
    response
}

/// bad_request for a head hyper read, unless it is acceptable.
pub fn refusal(parts: &http::request::Parts) -> Option<HyperResponse> {
    let fine = acceptable(parts.version, &parts.method, &parts.uri, &parts.headers);
    (!fine).then(|| bad_request(parts.version))
}

/// RFC 9112 3.2: absolute-form for http or https (any case), authority-form for CONNECT,
/// asterisk-form for OPTIONS, origin-form for any method.
fn form_fits(method: &Method, uri: &Uri) -> bool {
    match (uri.scheme_str(), uri.authority()) {
        (Some(scheme), _) => {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        }
        (None, Some(_)) => method == Method::CONNECT,
        (None, None) => uri.path() != "*" || method == Method::OPTIONS,
    }
}

/// `uri-host [":" port]` (RFC 9110 7.2), uri-host a reg-name (an IPv4 address among them) or a
/// bracketed IP-literal. Narrower than RFC 3986 where the env could name a host two ways or read
/// a list: no userinfo, no percent-encoding (the http crate refuses it in an authority's host),
/// no comma (Host is a singleton, so a comma means values combined), and the port digits that
/// fit a u16, never empty (`host:` would keep its colon in SERVER_NAME).
fn valid_host(value: &[u8]) -> bool {
    let (host, port) = match value.first() {
        Some(b'[') => match value.iter().position(|&b| b == b']') {
            Some(end) => value.split_at(end + 1),
            None => return false,
        },
        _ => value.split_at(value.iter().position(|&b| b == b':').unwrap_or(value.len())),
    };
    let port_ok = match port {
        [] => true,
        [b':', digits @ ..] => {
            crate::framing::digits(digits).is_some_and(|port| port <= u64::from(u16::MAX))
        }
        _ => false,
    };
    port_ok
        && match host {
            [b'[', literal @ .., b']'] => ip_literal(literal),
            _ => !host.is_empty() && host.iter().all(|&b| reg_name_byte(b)),
        }
}

/// RFC 3986's unreserved and sub-delims, the comma aside.
fn reg_name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~!$&'()*+;=".contains(&b)
}

/// An IP-literal between its brackets: an IPv6 address (no zone), or IPvFuture (`v`, hex digits,
/// `.`, then reg_name_byte or `:`).
fn ip_literal(literal: &[u8]) -> bool {
    let [b'v' | b'V', future @ ..] = literal else {
        let text = std::str::from_utf8(literal);
        return text.is_ok_and(|text| text.parse::<std::net::Ipv6Addr>().is_ok());
    };
    let Some(dot) = future.iter().position(|&b| b == b'.') else {
        return false;
    };
    let (digits, address) = (&future[..dot], &future[dot + 1..]);
    !digits.is_empty()
        && digits.iter().all(u8::is_ascii_hexdigit)
        && !address.is_empty()
        && address.iter().all(|&b| reg_name_byte(b) || b == b':')
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The parts of a head whose request line is `line` ("HTTP/2" for one over h2, its target the
    /// URI h2 builds of :scheme, :authority and :path) and whose header lines are `headers`, as
    /// the http crate reads them.
    fn head(line: &str, headers: &[&str]) -> (Version, Method, Uri, HeaderMap) {
        let mut words = line.split(' ');
        let (Some(method), Some(target), Some(version), None) =
            (words.next(), words.next(), words.next(), words.next())
        else {
            panic!("a request line: {line:?}");
        };
        let version = match version {
            "HTTP/1.0" => Version::HTTP_10,
            "HTTP/1.1" => Version::HTTP_11,
            "HTTP/2" => Version::HTTP_2,
            other => panic!("a version: {other:?}"),
        };
        let mut map = HeaderMap::new();
        for header in headers {
            let (name, value) = header.split_once(':').expect("a header line");
            let name = http::HeaderName::from_bytes(name.as_bytes()).expect("a header name");
            let value = http::HeaderValue::from_bytes(value.trim().as_bytes()).expect("a value");
            map.append(name, value);
        }
        let method = Method::from_bytes(method.as_bytes()).expect("a method");
        let uri = Uri::try_from(target).unwrap_or_else(|e| panic!("{target:?}: {e}"));
        (version, method, uri, map)
    }

    #[rustfmt::skip] // One request a row: line, headers, whether it reaches a worker.
    const HEADS: &[(&str, &[&str], bool)] = &[
        ("GET / HTTP/1.1",                          &["host: kino.test"],                true),
        ("GET / HTTP/1.1",                          &["Host: kino.test:8080"],           true),
        ("GET / HTTP/1.1",                          &["host: 127.0.0.1:080"],            true),
        ("GET / HTTP/1.1",                          &["host: [::1]:8080"],               true),
        ("GET / HTTP/1.1",                          &["host: [::ffff:192.0.2.1]"],       true),
        ("GET / HTTP/1.1",                          &["host: [v1.fe80::a+b]"],           true),
        ("GET / HTTP/1.1",                          &["host: under_score.example"],      true),
        ("GET / HTTP/1.1",                          &["host:"],                          true),
        ("GET / HTTP/1.0",                          &[],                                 true),
        ("GET http://abs.example/h?q HTTP/1.1",     &["host: kino.test"],                true),
        ("GET HTTPS://abs.example:8443/ HTTP/1.1",  &["host:"],                          true),
        ("CONNECT kino.test:443 HTTP/1.1",          &["host: kino.test:443"],            true),
        ("OPTIONS * HTTP/1.1",                      &["host: kino.test"],                true),
        ("GET /a[0]|^\"'?q[]={x}|^\\ HTTP/1.1",     &["host: kino.test"],                true),
        ("GET https://kino.test/ HTTP/2",           &[],                                 true),
        ("GET /x HTTP/2",                           &["host: kino.test"],                true),
        // A Host missing from HTTP/1.1, or repeated in any version.
        ("GET / HTTP/1.1",                          &[],                                 false),
        ("GET http://abs.example/ HTTP/1.1",        &[],                                 false),
        ("GET / HTTP/1.1",                          &["host: good.example", "host: evil.example"], false),
        ("GET / HTTP/1.0",                          &["host: a", "host: a"],             false),
        ("GET https://kino.test/ HTTP/2",           &["host: a", "host: b"],             false),
        // A Host that is no `uri-host [":" port]`, or that the env could read two ways.
        ("GET / HTTP/1.1",                          &["host: a b"],                      false),
        ("GET / HTTP/1.1",                          &["host: a@b"],                      false),
        ("GET / HTTP/1.1",                          &["host: a,b"],                      false),
        ("GET / HTTP/1.1",                          &["host: evil.com/x?"],              false),
        ("GET / HTTP/1.1",                          &["host: :80"],                      false),
        ("GET / HTTP/1.1",                          &["host: a:1:2"],                    false),
        ("GET / HTTP/1.1",                          &["host: a:+80"],                    false),
        ("GET / HTTP/1.1",                          &["host: a:99999"],                  false),
        ("GET / HTTP/1.1",                          &["host: a:"],                       false),
        ("GET / HTTP/1.1",                          &["host: a%2eb"],                    false),
        ("GET / HTTP/1.1",                          &["host: ::1"],                      false),
        ("GET / HTTP/1.1",                          &["host: [::1"],                     false),
        ("GET / HTTP/1.1",                          &["host: [kino.test]"],              false),
        ("GET / HTTP/1.1",                          &["host: [fe80::1%25en0]"],          false),
        ("GET / HTTP/1.1",                          &["host: caf\u{e9}.example"],        false),
        ("GET /x HTTP/2",                           &["host: a b"],                      false),
        // A target in a form its method may not use, or naming userinfo or another scheme.
        ("GET evil.example:443 HTTP/1.1",           &["host: good.example"],             false),
        ("GET * HTTP/1.1",                          &["host: kino.test"],                false),
        ("GET http://admin:pw@abs.example/h HTTP/1.1", &["host: abs.example"],           false),
        ("GET ftp://abs.example/h HTTP/1.1",        &["host: abs.example"],              false),
        ("GET https://admin@kino.test/ HTTP/2",     &[],                                 false),
        // A raw brace or backslash in the path, or a byte past ASCII anywhere in the target.
        ("GET /a{b} HTTP/1.1",                      &["host: kino.test"],                false),
        ("GET /a\\b HTTP/1.1",                      &["host: kino.test"],                false),
        ("GET http://abs.example/{x} HTTP/1.1",     &["host: kino.test"],                false),
        ("GET /caf\u{e9} HTTP/1.1",                 &["host: kino.test"],                false),
        ("GET /?q=caf\u{e9} HTTP/1.1",              &["host: kino.test"],                false),
        ("GET /{x} HTTP/2",                         &["host: kino.test"],                false),
    ];

    #[test]
    fn a_request_reaches_a_worker_only_with_one_valid_host_and_a_target_its_method_allows() {
        let wrong: Vec<String> = HEADS
            .iter()
            .filter(|&&(line, headers, valid)| {
                let (version, method, uri, map) = head(line, headers);
                acceptable(version, &method, &uri, &map) != valid
            })
            .map(|&(line, headers, valid)| {
                let verdict = if valid { "refused" } else { "accepted" };
                format!("{verdict}: {line:?} {headers:?}")
            })
            .collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// The env's host cache keys a Host and an authority by their bytes alike: a Host that
    /// reaches a worker splits (request.rs) into the name and port the http crate reads of an
    /// authority of the same bytes, so one key never holds two names.
    #[test]
    fn an_accepted_host_splits_as_an_authority_of_its_bytes() {
        let lines = HEADS.iter().flat_map(|&(_, headers, _)| headers);
        let values = lines.filter_map(|line| Some(line.split_once(':')?.1.trim()));
        for host in values.filter(|host| !host.is_empty() && valid_host(host.as_bytes())) {
            let authority: http::uri::Authority = host.parse().expect("an authority");
            let port = authority.port_u16();
            let named = (authority.host().to_string(), port.unwrap_or(1));
            assert_eq!(crate::request::split_host_port(host, 1), named, "{host}");
            let names_port = crate::request::named_port(host).is_some();
            assert_eq!(names_port, port.is_some(), "{host}");
        }
    }

    #[test]
    fn the_400_closes_an_http1_connection_and_leaves_an_h2_one_open() {
        for (version, closes) in [(Version::HTTP_11, true), (Version::HTTP_2, false)] {
            let response = bad_request(version);
            assert_eq!(response.status(), 400, "{version:?}");
            let close = response.headers().get(http::header::CONNECTION);
            assert_eq!(close.is_some_and(|v| v == "close"), closes, "{version:?}");
        }
    }
}
