use super::*;

fn test_store(endpoint: &str) -> S3Store {
    opendal::install_default();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let op = {
        let _guard = runtime.enter();
        BlockingOperator::new(
            Operator::new(
                S3::default()
                    .bucket("test")
                    .region("test")
                    .endpoint(endpoint)
                    .access_key_id("test")
                    .secret_access_key("test"),
            )
            .unwrap()
            .with_context(opendal::OperationContext::new().with_http_transport(
                opendal::HttpTransporter::new(transport::ConditionalTransport::default()),
            ))
            .layer(opendal::layers::TimeoutLayer::new()),
        )
        .unwrap()
    };
    S3Store {
        inner: Arc::new(StoreInner {
            namespace: "test".into(),
            op,
            cas_etags: Mutex::default(),
            _runtime: runtime,
        }),
    }
}

#[test]
fn range_stream_delivers_first_block_before_http_body_finishes_without_head() {
    use std::io::{Read, Write};
    use std::sync::mpsc;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (release, wait) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            socket.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        let request = String::from_utf8(request).unwrap().to_lowercase();
        assert!(request.starts_with("get "));
        assert!(request.contains("range: bytes=65536-196607"));
        socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 131072\r\nContent-Range: bytes 65536-196607/262144\r\nConnection: close\r\n\r\n").unwrap();
        socket.write_all(&vec![7; 65536]).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        socket.write_all(&vec![8; 65536]).unwrap();
    });
    let store = test_store(&endpoint);
    let (first, received) = mpsc::channel();
    let worker = thread::spawn(move || {
        let mut bytes = Vec::new();
        store
            .stream_range("object", 262144, 65536, 131072, &mut |chunk| {
                bytes.extend_from_slice(chunk);
                if bytes.len() == 65536 {
                    first.send(()).unwrap();
                }
                Ok(())
            })
            .unwrap();
        bytes
    });
    let early = received.recv_timeout(Duration::from_secs(2));
    release.send(()).unwrap();
    server.join().unwrap();
    let bytes = worker.join().unwrap();
    assert!(early.is_ok(), "reader buffered the whole HTTP body");
    assert_eq!(&bytes[..65536], &vec![7; 65536]);
    assert_eq!(&bytes[65536..], &vec![8; 65536]);
}

#[test]
fn bounded_read_size_checks_reject_limit_plus_one_and_wrong_exact_size() {
    validate_content_length("object", 1024, 1024, None).unwrap();
    assert!(validate_content_length("object", 1025, 1024, None)
        .unwrap_err()
        .contains("exceeds limit"));
    validate_content_length("object", 1024, 2048, Some(1024)).unwrap();
    assert!(validate_content_length("object", 1023, 2048, Some(1024))
        .unwrap_err()
        .contains("differs from expected"));
    assert!(checked_range_end(u64::MAX).is_err());

    let missing = opendal::Error::new(ErrorKind::NotFound, "missing");
    assert!(optional_not_found(true, &missing));
    assert!(!optional_not_found(false, &missing));
    let denied = opendal::Error::new(ErrorKind::PermissionDenied, "denied");
    assert!(!optional_not_found(true, &denied));
}

#[test]
fn buffered_range_retries_a_partial_http_body_without_replaying_partial_bytes() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        for attempt in 0..2 {
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(std::time::Instant::now() < deadline, "missing range retry");
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("accept: {error}"),
                }
            };
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                socket.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            let request = String::from_utf8(request).unwrap().to_lowercase();
            assert!(request.starts_with("get "));
            assert!(request.contains("range: bytes=4096-8191"));
            socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4096\r\nContent-Range: bytes 4096-8191/8192\r\nConnection: close\r\n\r\n").unwrap();
            if attempt == 0 {
                socket.write_all(&[3; 1024]).unwrap();
                // Drop the connection mid-body. None of these bytes may escape
                // the failed attempt's private buffer into the retry result.
            } else {
                socket.write_all(&[9; 4096]).unwrap();
            }
        }
    });
    let store = test_store(&endpoint);
    let result = store.read_range_exact("object", 8192, 4096, 4096);
    server.join().unwrap();
    assert_eq!(result.unwrap(), vec![9; 4096]);
    let denied = opendal::Error::new(ErrorKind::PermissionDenied, "denied");
    let mapped = buffered_read_error(std::io::Error::other(denied));
    assert_eq!(mapped.kind(), ErrorKind::PermissionDenied);
    assert!(!mapped.is_temporary());
}

type Exchange = (
    &'static str,
    (&'static str, &'static str),
    http::Response<&'static str>,
);

// Exercise the blocking operator over HTTP. Check the complete request trace in
// the test thread, including any unexpected HEADs or unconditional PUTs.
fn with_s3_script(exchanges: Vec<Exchange>, exercise: impl FnOnce(&S3Store)) {
    use axum::{extract::Request, Router};
    use std::collections::VecDeque;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let store = test_store(&format!("http://{}", listener.local_addr().unwrap()));
    let (expected, responses): (Vec<_>, VecDeque<_>) = exchanges
        .into_iter()
        .map(|(method, header, response)| ((method, header), response))
        .unzip();
    let responses = Arc::new(Mutex::new(responses));
    let (send, received) = std::sync::mpsc::channel();
    let app = Router::new().fallback(move |req: Request| {
        let (parts, _) = req.into_parts();
        send.send((parts.method, parts.headers)).unwrap();
        let response = responses.lock().unwrap().pop_front().unwrap_or_else(|| {
            http::Response::builder()
                .status(400)
                .body("unexpected request")
                .unwrap()
        });
        async move { response.map(axum::body::Body::from) }
    });
    store.inner._runtime.spawn(async move {
        axum::serve(tokio::net::TcpListener::from_std(listener).unwrap(), app)
            .await
            .unwrap();
    });
    exercise(&store);
    let actual: Vec<_> = received.try_iter().collect();
    assert_eq!(actual.len(), expected.len(), "observed {actual:?}");
    for ((method, headers), (expected_method, (name, value))) in actual.iter().zip(expected) {
        assert_eq!(method.as_str(), expected_method);
        if !name.is_empty() {
            assert_eq!(headers.get(name).and_then(|v| v.to_str().ok()), Some(value));
        }
    }
}

#[test]
fn small_bounded_reads_issue_one_suffix_get_and_enforce_the_limit() {
    let full = || {
        http::Response::builder()
            .status(206)
            .header("Content-Range", "bytes 0-2/3")
            .body("abc")
            .unwrap()
    };
    with_s3_script(
        vec![
            ("GET", ("range", "bytes=-1048577"), full()),
            ("GET", ("range", "bytes=-4"), full()),
            ("GET", ("range", "bytes=-3"), full()),
            (
                "GET",
                ("range", "bytes=-1"),
                http::Response::builder()
                    .status(404)
                    .body("<Error><Code>NoSuchKey</Code></Error>")
                    .unwrap(),
            ),
        ],
        |store| {
            assert_eq!(store.read_bounded("object", 1024 * 1024).unwrap(), b"abc");
            assert_eq!(
                store.read_optional_bounded("object", 3).unwrap().as_deref(),
                Some(&b"abc"[..])
            );
            assert!(store
                .read_bounded("object", 2)
                .unwrap_err()
                .contains("limit"));
            assert_eq!(store.read_optional_bounded("missing", 0).unwrap(), None);
        },
    );
}

#[test]
fn cas_uses_one_conditional_put_for_create_and_cached_etag_and_recovers_from_stale_etags() {
    let written = |etag| {
        http::Response::builder()
            .header("ETag", etag)
            .body("")
            .unwrap()
    };
    let conflict = || http::Response::builder().status(412).body("").unwrap();
    let head = |etag| {
        http::Response::builder()
            .header("ETag", etag)
            .header("Content-Length", "1")
            .body("")
            .unwrap()
    };
    let get = |byte| http::Response::builder().body(byte).unwrap();
    with_s3_script(
        vec![
            ("PUT", ("if-none-match", "*"), written("\"v1\"")),
            ("PUT", ("if-match", "\"v1\""), written("\"v2\"")),
            // Same bytes rewritten externally with a new ETag.
            ("PUT", ("if-match", "\"v2\""), conflict()),
            ("HEAD", ("", ""), head("\"v3\"")),
            ("GET", ("if-match", "\"v3\""), get("b")),
            ("PUT", ("if-match", "\"v3\""), written("\"v4\"")),
            // A different value must survive a stale cached CAS.
            ("PUT", ("if-match", "\"v4\""), conflict()),
            ("HEAD", ("", ""), head("\"v5\"")),
            ("GET", ("if-match", "\"v5\""), get("x")),
            ("PUT", ("if-none-match", "*"), conflict()),
        ],
        |store| {
            assert!(store.compare_and_swap("pointer", None, b"a").unwrap());
            assert!(store.compare_and_swap("pointer", Some(b"a"), b"b").unwrap());
            assert!(store.compare_and_swap("pointer", Some(b"b"), b"c").unwrap());
            assert!(!store.compare_and_swap("pointer", Some(b"c"), b"d").unwrap());
            assert!(!store.compare_and_swap("pointer", None, b"a").unwrap());
        },
    );
}
