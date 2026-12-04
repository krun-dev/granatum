use super::*;

#[test]
fn whole_object_stream_delivers_first_block_before_http_body_finishes_without_head() {
    use std::io::{Read, Write};
    use std::sync::mpsc;
    opendal::install_default();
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
        assert!(request.contains("range: bytes=0-131071"));
        socket.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 131072\r\nContent-Range: bytes 0-131071/131072\r\nConnection: close\r\n\r\n").unwrap();
        socket.write_all(&vec![7; 65536]).unwrap();
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        socket.write_all(&vec![8; 65536]).unwrap();
    });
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
                    .endpoint(&endpoint)
                    .access_key_id("test")
                    .secret_access_key("test"),
            )
            .unwrap()
            .layer(opendal::layers::TimeoutLayer::new()),
        )
        .unwrap()
    };
    let store = S3Store {
        inner: Arc::new(StoreInner {
            namespace: "test".into(),
            op,
            _runtime: runtime,
        }),
    };
    let (first, received) = mpsc::channel();
    let worker = thread::spawn(move || {
        let mut bytes = Vec::new();
        store
            .stream_immutable(
                &crate::model::objects::ObjectRef {
                    key: "object".into(),
                    size: 131072,
                    digest: [0; 32],
                },
                &mut |chunk| {
                    bytes.extend_from_slice(chunk);
                    if bytes.len() == 65536 {
                        first.send(()).unwrap();
                    }
                    Ok(())
                },
            )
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
    opendal::install_default();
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
                    .endpoint(&endpoint)
                    .access_key_id("test")
                    .secret_access_key("test"),
            )
            .unwrap(),
        )
        .unwrap()
    };
    let store = S3Store {
        inner: Arc::new(StoreInner {
            namespace: "retry-test".into(),
            op,
            _runtime: runtime,
        }),
    };
    let result = store.read_range("object", 8192, 4096, 4096);
    server.join().unwrap();
    assert_eq!(result.unwrap(), vec![9; 4096]);
    let denied = opendal::Error::new(ErrorKind::PermissionDenied, "denied");
    let mapped = buffered_read_error(std::io::Error::other(denied));
    assert_eq!(mapped.kind(), ErrorKind::PermissionDenied);
    assert!(!mapped.is_temporary());
}
