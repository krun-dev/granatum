//! Preserve conditional PUT semantics across S3-compatible vendor error codes.
use http::{Method, Request, Response, StatusCode};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter};

#[cfg(feature = "benchmarks")]
static COUNTERS: [std::sync::atomic::AtomicU64; 8] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 8];

#[cfg(feature = "benchmarks")]
pub(super) fn counters() -> [u64; 8] {
    std::array::from_fn(|index| COUNTERS[index].load(std::sync::atomic::Ordering::Relaxed))
}

#[derive(Debug, Default)]
pub(super) struct ConditionalTransport {
    inner: HttpTransporter,
}

impl HttpTransport for ConditionalTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        #[cfg(feature = "benchmarks")]
        {
            let index = match request.method().as_str() {
                "GET" => 0,
                "HEAD" => 1,
                "PUT" => 2,
                "POST" => 3,
                "DELETE" => 4,
                _ => 5,
            };
            COUNTERS[index].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let conditional_put = request.method() == Method::PUT
            && (request.headers().contains_key(http::header::IF_MATCH)
                || request.headers().contains_key(http::header::IF_NONE_MATCH));
        let response = match self.inner.fetch(request).await {
            Ok(response) => response,
            Err(error) => {
                #[cfg(feature = "benchmarks")]
                COUNTERS[7].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(error);
            }
        };
        #[cfg(feature = "benchmarks")]
        if response.status().is_client_error() || response.status().is_server_error() {
            COUNTERS[6].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if conditional_put && response.status() == StatusCode::PRECONDITION_FAILED {
            // OpenDAL 0.59.5 reclassifies an unknown XML error code as Unexpected,
            // even for HTTP 412. TOS uses ConditionNotMet for conditional PUTs.
            // The actual status and our condition-bearing request establish the
            // precondition failure; never infer it from arbitrary error text.
            let (parts, mut body) = response.into_parts();
            use opendal::raw::oio::ReadStream;
            let _ = body.read_all().await;
            return Err(opendal::raw::with_error_response_context(
                Error::new(
                    ErrorKind::ConditionNotMatch,
                    "conditional PUT returned HTTP 412",
                ),
                parts,
            ));
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct VendorResponse(StatusCode);
    impl HttpTransport for VendorResponse {
        async fn fetch(&self, _: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            let body = Buffer::from("<Error><Code>ConditionNotMet</Code></Error>");
            let length = body.len() as u64;
            Ok(Response::builder()
                .status(self.0)
                .body(HttpBody::new(
                    futures_util::stream::iter([Ok(body)]),
                    Some(length),
                ))
                .unwrap())
        }
    }

    #[test]
    fn condition_bearing_put_412_is_a_conflict_but_other_responses_are_preserved() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            for (method, condition, status, rejected) in [
                (
                    Method::PUT,
                    Some("if-match"),
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (
                    Method::PUT,
                    Some("if-none-match"),
                    StatusCode::PRECONDITION_FAILED,
                    true,
                ),
                (Method::PUT, None, StatusCode::PRECONDITION_FAILED, false),
                (
                    Method::GET,
                    Some("if-match"),
                    StatusCode::PRECONDITION_FAILED,
                    false,
                ),
                (Method::PUT, Some("if-match"), StatusCode::FORBIDDEN, false),
                (Method::PUT, Some("if-match"), StatusCode::OK, false),
            ] {
                let transport = ConditionalTransport {
                    inner: HttpTransporter::new(VendorResponse(status)),
                };
                let mut request = Request::builder()
                    .method(method)
                    .uri("https://example.invalid/key");
                if let Some(condition) = condition {
                    request = request.header(condition, "*");
                }
                let result = transport.fetch(request.body(Buffer::new()).unwrap()).await;
                if rejected {
                    assert_eq!(
                        result.err().expect("precondition must fail").kind(),
                        ErrorKind::ConditionNotMatch
                    );
                } else {
                    assert_eq!(result.unwrap().status(), status);
                }
            }
        });
    }
}
