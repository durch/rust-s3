use base64::Engine;
use base64::engine::general_purpose;
use hmac::Mac;
use quick_xml::se::to_string;
use std::collections::HashMap;
#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
use std::pin::Pin;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc2822;
use url::Url;

use crate::LONG_DATETIME;
use crate::bucket::Bucket;
use crate::command::Command;
use crate::error::S3Error;
use crate::signing;
use bytes::Bytes;
use http::HeaderMap;
use http::header::{
    ACCEPT, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, DATE, HOST, HeaderName, RANGE,
};

#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
use futures_util::Stream;

/// `Url` resolves dot segments, even percent-encoded ones, so a key containing
/// them is signed and sent as a different object. Above the root, that is a
/// different bucket with path-style URLs.
fn check_dot_segments(key: &str, resolve: bool) -> Result<(), S3Error> {
    let mut depth = 0usize;
    for segment in key.split('/') {
        match segment {
            "." | ".." if !resolve => return Err(S3Error::DotSegmentInObjectKey),
            "." => {}
            ".." => {
                depth = depth
                    .checked_sub(1)
                    .ok_or(S3Error::ObjectKeyOutsideBucket)?;
            }
            _ => depth += 1,
        }
    }
    Ok(())
}

#[derive(Debug)]

pub struct ResponseData {
    bytes: Bytes,
    status_code: u16,
    headers: HashMap<String, String>,
}

#[cfg(all(
    test,
    any(feature = "sync", feature = "with-tokio", feature = "with-async-std")
))]
mod generated_bodyless_header_tests {
    use super::Request;
    use crate::bucket::Bucket;
    use crate::command::Command;
    use crate::error::S3Error;
    use crate::region::Region;
    use awscreds::Credentials;
    use http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};

    #[cfg(feature = "sync")]
    type BackendRequest<'a> = crate::request::blocking::AttoRequest<'a>;
    #[cfg(all(not(feature = "sync"), feature = "with-tokio"))]
    type BackendRequest<'a> = crate::request::tokio_backend::ReqwestRequest<'a>;
    #[cfg(all(
        not(feature = "sync"),
        not(feature = "with-tokio"),
        feature = "with-async-std"
    ))]
    type BackendRequest<'a> = crate::request::async_std_backend::SurfRequest<'a>;

    #[maybe_async::maybe_async]
    async fn make_request<'a>(
        bucket: &'a Bucket,
        command: Command<'a>,
    ) -> Result<BackendRequest<'a>, S3Error> {
        BackendRequest::new(bucket, "key", command).await
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn custom_endpoint_path_stays_in_url_but_not_host_authority() {
        use http::header::{AUTHORIZATION, HOST};
        use url::Url;

        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        let bucket = Bucket::new(
            "bucket",
            Region::Custom {
                region: "us-east-1".to_owned(),
                endpoint: "https://project.example:8443/storage/v1/s3".to_owned(),
            },
            credentials,
        )
        .unwrap()
        .with_path_style();

        let request = make_request(&bucket, Command::GetObject).await.unwrap();
        let request_url = request.url().unwrap();
        assert_eq!(
            request_url.as_str(),
            "https://project.example:8443/storage/v1/s3/bucket/key"
        );

        let headers = request.headers().await.unwrap();
        assert_eq!(headers[HOST], "project.example:8443");
        let mut signing_headers = headers.clone();
        signing_headers.remove(AUTHORIZATION);
        signing_headers.remove(http::header::DATE);
        let canonical_request = request.canonical_request(&signing_headers).unwrap();
        let canonical_lines = canonical_request.lines().collect::<Vec<_>>();
        assert_eq!(canonical_lines[0], "GET");
        assert_eq!(canonical_lines[1], "/storage/v1/s3/bucket/key");
        assert!(canonical_request.contains("\nhost:project.example:8443\n"));
        assert!(!canonical_request.contains("\nhost:project.example:8443/storage"));
        let signed_headers = headers[AUTHORIZATION]
            .to_str()
            .unwrap()
            .split("SignedHeaders=")
            .nth(1)
            .unwrap()
            .split(',')
            .next()
            .unwrap();
        assert!(signed_headers.split(';').any(|header| header == "host"));

        let presigned = bucket.presign_get("/key", 3600, None).await.unwrap();
        let presigned_url = Url::parse(&presigned).unwrap();
        assert_eq!(presigned_url.host_str(), Some("project.example"));
        assert_eq!(presigned_url.port(), Some(8443));
        assert_eq!(presigned_url.path(), "/storage/v1/s3/bucket/key");
        assert!(
            presigned_url
                .query_pairs()
                .any(|(key, _)| key == "X-Amz-Signature")
        );
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn dot_segment_keys_are_rejected_before_any_request() {
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        let bucket = Bucket::new(
            "bucket",
            Region::Custom {
                region: "us-east-1".to_owned(),
                endpoint: format!("http://{}", listener.local_addr().unwrap()),
            },
            credentials,
        )
        .unwrap()
        .with_path_style();

        for key in [
            "users/alice/../bob/private.txt",
            "/users/alice/../bob/private.txt",
            "../other-bucket/key",
            "/../other-bucket/key",
            "users/./alice",
            "users/alice/..",
            "users/alice/.",
            "..",
            ".",
        ] {
            let errors = [
                bucket.get_object(key).await.err(),
                bucket.head_object(key).await.err(),
                bucket.put_object(key, b"content").await.err(),
                bucket.delete_object(key).await.err(),
                bucket.presign_get(key, 3600, None).await.err(),
                bucket.presign_put(key, 3600, None, None).await.err(),
                bucket.presign_delete(key, 3600).await.err(),
                bucket
                    .initiate_multipart_upload(key, "text/plain")
                    .await
                    .err(),
                bucket.abort_upload(key, "upload-id").await.err(),
            ];
            for (operation, error) in errors.iter().enumerate() {
                assert!(
                    matches!(error, Some(S3Error::DotSegmentInObjectKey)),
                    "{key}, operation {operation}: {error:?}"
                );
            }
        }

        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn dot_segment_keys_resolve_within_the_bucket_when_enabled() {
        use std::time::Duration;
        use url::Url;

        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        // Later builder calls must keep the setting.
        let bucket = Bucket::new(
            "bucket",
            "us-east-1".parse::<Region>().unwrap(),
            credentials,
        )
        .unwrap()
        .with_dot_segments_resolved()
        .with_path_style()
        .with_listobjects_v1()
        .with_extra_headers(Default::default())
        .unwrap()
        .with_extra_query(Default::default())
        .unwrap()
        .with_request_timeout(Duration::from_secs(1))
        .unwrap();

        for (key, path) in [
            ("a/../b", "/bucket/b"),
            ("/a/../b", "/bucket/b"),
            ("./file.txt", "/bucket/file.txt"),
            ("a/./b", "/bucket/a/b"),
            ("a/b/../../c", "/bucket/c"),
            ("a//../b", "/bucket/a/b"),
            ("a/..", "/bucket/"),
        ] {
            let presigned = bucket.presign_get(key, 3600, None).await.unwrap();
            assert_eq!(Url::parse(&presigned).unwrap().path(), path, "{key}");
        }

        for key in [
            "..",
            "../other-bucket/key",
            "/../other-bucket/key",
            "./../other-bucket/key",
            "a/../../other-bucket/key",
            "a/../../bucket/key",
        ] {
            let result = bucket.presign_get(key, 3600, None).await;
            assert!(
                matches!(result, Err(S3Error::ObjectKeyOutsideBucket)),
                "{key}: {result:?}"
            );
        }
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn keys_resembling_dot_segments_keep_their_path() {
        use url::Url;

        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        let bucket = Bucket::new(
            "bucket",
            "us-east-1".parse::<Region>().unwrap(),
            credentials,
        )
        .unwrap()
        .with_path_style();

        for (key, path) in [
            ("a/...", "/bucket/a/..."),
            ("a/..b/c", "/bucket/a/..b/c"),
            ("a/b../c", "/bucket/a/b../c"),
            ("a/.hidden", "/bucket/a/.hidden"),
            ("a//b/", "/bucket/a//b/"),
            ("a/%2e%2e/b", "/bucket/a/%252e%252e/b"),
            ("a/%2E%2E/b", "/bucket/a/%252E%252E/b"),
            ("a/.%2e/b", "/bucket/a/.%252e/b"),
            ("a\\..\\b", "/bucket/a%5C..%5Cb"),
            ("a/.\t./b", "/bucket/a/.%09./b"),
        ] {
            let presigned = bucket.presign_get(key, 3600, None).await.unwrap();
            assert_eq!(Url::parse(&presigned).unwrap().path(), path, "{key:?}");
        }
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn delete_object_does_not_sign_generated_body_headers() {
        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        let mut bucket = Bucket::new(
            "bucket",
            "us-east-1".parse::<Region>().unwrap(),
            credentials,
        )
        .unwrap();
        bucket.add_header("x-test-caller-extra", "kept");
        let request = make_request(&bucket, Command::DeleteObject).await.unwrap();
        let headers = request.headers().await.unwrap();

        assert!(!headers.contains_key(CONTENT_LENGTH));
        assert!(!headers.contains_key(CONTENT_TYPE));
        assert_eq!(headers["x-test-caller-extra"], "kept");
        let authorization = headers[AUTHORIZATION].to_str().unwrap();
        assert!(!authorization.contains("content-length"));
        assert!(!authorization.contains("content-type"));
        assert!(authorization.contains("x-test-caller-extra"));

        for command in [Command::GetObject, Command::HeadObject] {
            let request = make_request(&bucket, command).await.unwrap();
            let headers = request.headers().await.unwrap();
            assert!(!headers.contains_key(CONTENT_LENGTH));
            assert!(!headers.contains_key(CONTENT_TYPE));
        }

        bucket.add_header("content-length", "0");
        bucket.add_header("content-type", "application/caller");
        let request = make_request(&bucket, Command::DeleteObject).await.unwrap();
        let headers = request.headers().await.unwrap();
        assert_eq!(headers[CONTENT_LENGTH], "0");
        assert_eq!(headers[CONTENT_TYPE], "application/caller");
    }

    #[maybe_async::test(
        feature = "sync",
        async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
        async(
            all(not(feature = "sync"), feature = "with-async-std"),
            async_std::test
        )
    )]
    async fn generated_body_headers_remain_for_put_and_xml_post() {
        let credentials =
            Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap();
        let bucket = Bucket::new(
            "bucket",
            "us-east-1".parse::<Region>().unwrap(),
            credentials,
        )
        .unwrap();

        let empty_put = Command::PutObject {
            content: b"",
            content_type: "application/test",
            custom_headers: None,
            multipart: None,
        };
        let request = make_request(&bucket, empty_put).await.unwrap();
        let headers = request.headers().await.unwrap();
        assert_eq!(headers[CONTENT_LENGTH], "0");
        assert_eq!(headers[CONTENT_TYPE], "application/test");

        let put = Command::PutObject {
            content: b"abc",
            content_type: "application/test",
            custom_headers: None,
            multipart: None,
        };
        let request = make_request(&bucket, put).await.unwrap();
        let headers = request.headers().await.unwrap();
        assert_eq!(headers[CONTENT_LENGTH], "3");
        assert_eq!(headers[CONTENT_TYPE], "application/test");
        assert!(
            headers[AUTHORIZATION]
                .to_str()
                .unwrap()
                .contains("content-length")
        );
        assert!(
            headers[AUTHORIZATION]
                .to_str()
                .unwrap()
                .contains("content-type")
        );

        let request = make_request(&bucket, Command::CopyObject { from: "/source" })
            .await
            .unwrap();
        let headers = request.headers().await.unwrap();
        assert!(!headers.contains_key(CONTENT_LENGTH));
        assert!(!headers.contains_key(CONTENT_TYPE));
        assert_eq!(headers["x-amz-copy-source"], "/source");

        let post = Command::CompleteMultipartUpload {
            upload_id: "upload-id",
            data: crate::serde_types::CompleteMultipartUploadData {
                parts: vec![crate::serde_types::Part {
                    part_number: 1,
                    etag: "etag".into(),
                }],
            },
        };
        let expected_length = post.content_length().unwrap();
        let request = make_request(&bucket, post).await.unwrap();
        let headers = request.headers().await.unwrap();
        assert_eq!(headers[CONTENT_LENGTH], expected_length.to_string());
        assert_eq!(headers[CONTENT_TYPE], "application/xml");
        assert!(
            headers[AUTHORIZATION]
                .to_str()
                .unwrap()
                .contains("content-length")
        );
        assert!(
            headers[AUTHORIZATION]
                .to_str()
                .unwrap()
                .contains("content-type")
        );
    }
}

#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
pub type DataStream = Pin<Box<dyn Stream<Item = StreamItem> + Send>>;
#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
pub type StreamItem = Result<Bytes, S3Error>;

#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
pub struct ResponseDataStream {
    bytes: DataStream,
    pending: Option<Bytes>,
    pub status_code: u16,
}

#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
impl ResponseDataStream {
    /// Create a response stream from its body stream and HTTP status code.
    ///
    /// ```
    /// use bytes::Bytes;
    /// use futures_util::stream;
    /// use s3::request::ResponseDataStream;
    ///
    /// let body = Box::pin(stream::iter([Ok(Bytes::from_static(b"object data"))]));
    /// let response = ResponseDataStream::new(body, 200);
    /// assert_eq!(response.status_code, 200);
    /// ```
    pub fn new(bytes: DataStream, status_code: u16) -> Self {
        Self {
            bytes,
            pending: None,
            status_code,
        }
    }

    /// Access this response as a byte stream.
    ///
    /// Any bytes buffered by a partial `AsyncRead` are yielded before the
    /// underlying body, so switching between stream and reader access does not
    /// lose data.
    pub fn bytes(&mut self) -> &mut Self {
        self
    }
}

#[cfg(any(feature = "with-tokio", feature = "with-async-std"))]
impl Stream for ResponseDataStream {
    type Item = StreamItem;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if let Some(pending) = self.pending.take() {
            return std::task::Poll::Ready(Some(Ok(pending)));
        }

        self.bytes.as_mut().poll_next(cx)
    }
}

impl From<ResponseData> for Vec<u8> {
    fn from(data: ResponseData) -> Vec<u8> {
        data.to_vec()
    }
}

impl ResponseData {
    pub fn new(bytes: Bytes, status_code: u16, headers: HashMap<String, String>) -> ResponseData {
        ResponseData {
            bytes,
            status_code,
            headers,
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub fn to_vec(self) -> Vec<u8> {
        self.bytes.to_vec()
    }

    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub fn bytes_mut(&mut self) -> &mut Bytes {
        &mut self.bytes
    }

    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub fn status_code(&self) -> u16 {
        self.status_code
    }

    pub fn as_str(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(self.as_slice())
    }

    pub fn to_string(&self) -> Result<String, std::str::Utf8Error> {
        std::str::from_utf8(self.as_slice()).map(|s| s.to_string())
    }

    pub fn headers(&self) -> HashMap<String, String> {
        self.headers.clone()
    }
}

use std::fmt;

impl fmt::Display for ResponseData {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "Status code: {}\n Data: {}",
            self.status_code(),
            self.to_string()
                .unwrap_or_else(|_| "Data could not be cast to UTF string".to_string())
        )
    }
}

#[cfg(feature = "with-tokio")]
impl tokio::io::AsyncRead for ResponseDataStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return std::task::Poll::Ready(Ok(()));
        }

        loop {
            match Stream::poll_next(self.as_mut(), cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    if chunk.is_empty() {
                        continue;
                    }

                    let amt = std::cmp::min(chunk.len(), buf.remaining());
                    buf.put_slice(&chunk[..amt]);

                    if amt < chunk.len() {
                        self.pending = Some(chunk.slice(amt..));
                    }

                    return std::task::Poll::Ready(Ok(()));
                }
                std::task::Poll::Ready(Some(Err(error))) => {
                    return std::task::Poll::Ready(Err(std::io::Error::other(error)));
                }
                std::task::Poll::Ready(None) => {
                    return std::task::Poll::Ready(Ok(()));
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

#[cfg(feature = "with-async-std")]
impl async_std::io::Read for ResponseDataStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if buf.is_empty() {
            return std::task::Poll::Ready(Ok(0));
        }

        loop {
            match Stream::poll_next(self.as_mut(), cx) {
                std::task::Poll::Ready(Some(Ok(chunk))) => {
                    if chunk.is_empty() {
                        continue;
                    }

                    let amt = std::cmp::min(chunk.len(), buf.len());
                    buf[..amt].copy_from_slice(&chunk[..amt]);

                    if amt < chunk.len() {
                        self.pending = Some(chunk.slice(amt..));
                    }

                    return std::task::Poll::Ready(Ok(amt));
                }
                std::task::Poll::Ready(Some(Err(error))) => {
                    return std::task::Poll::Ready(Err(std::io::Error::other(error)));
                }
                std::task::Poll::Ready(None) => {
                    return std::task::Poll::Ready(Ok(0));
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

/// The authority of an endpoint host, dropping any path that follows it.
///
/// A custom endpoint may carry a path, as Supabase Storage's
/// `https://<project>.supabase.co/storage/v1/s3` does, and `Region::host`
/// keeps it so that `Bucket::url` can place the bucket and key underneath.
/// RFC 9110 §7.2 defines `Host` as `uri-host [ ":" port ]`, so that path
/// cannot travel in the header.
fn authority_of(host: &str) -> &str {
    match host.find('/') {
        Some(position) => &host[..position],
        None => host,
    }
}

#[maybe_async::maybe_async]
pub trait Request {
    type Response;
    type HeaderMap;

    async fn response(&self) -> Result<Self::Response, S3Error>;
    async fn response_data(&self, etag: bool) -> Result<ResponseData, S3Error>;
    #[cfg(feature = "with-tokio")]
    async fn response_data_to_writer<T: tokio::io::AsyncWrite + Send + Unpin + ?Sized>(
        &self,
        writer: &mut T,
    ) -> Result<u16, S3Error>;
    #[cfg(feature = "with-async-std")]
    async fn response_data_to_writer<T: async_std::io::Write + Send + Unpin + ?Sized>(
        &self,
        writer: &mut T,
    ) -> Result<u16, S3Error>;
    #[cfg(feature = "sync")]
    fn response_data_to_writer<T: std::io::Write + Send + ?Sized>(
        &self,
        writer: &mut T,
    ) -> Result<u16, S3Error>;
    #[cfg(any(feature = "with-async-std", feature = "with-tokio"))]
    async fn response_data_to_stream(&self) -> Result<ResponseDataStream, S3Error>;
    async fn response_header(&self) -> Result<(Self::HeaderMap, u16), S3Error>;
    async fn response_status(&self) -> Result<u16, S3Error> {
        let (_, status_code) = self.response_header().await?;
        Ok(status_code)
    }
    fn datetime(&self) -> OffsetDateTime;
    fn bucket(&self) -> Bucket;
    fn command(&self) -> Command<'_>;
    fn path(&self) -> String;

    async fn signing_key(&self) -> Result<Vec<u8>, S3Error> {
        signing::signing_key(
            &self.datetime(),
            &self
                .bucket()
                .secret_key()
                .await?
                .expect("Secret key must be provided to sign headers, found None"),
            &self.bucket().region(),
            "s3",
        )
    }

    fn request_body(&self) -> Result<Vec<u8>, S3Error> {
        let result = if let Command::PutObject { content, .. } = self.command() {
            Vec::from(content)
        } else if let Command::PutObjectTagging { tags } = self.command() {
            Vec::from(tags)
        } else if let Command::UploadPart { content, .. } = self.command() {
            Vec::from(content)
        } else if let Command::CompleteMultipartUpload { data, .. } = &self.command() {
            let body = data.to_string();
            body.as_bytes().to_vec()
        } else if let Command::CreateBucket { config } = &self.command() {
            if let Some(payload) = config.location_constraint_payload() {
                Vec::from(payload)
            } else {
                Vec::new()
            }
        } else if let Command::PutBucketLifecycle { configuration, .. } = &self.command() {
            quick_xml::se::to_string(configuration)?.as_bytes().to_vec()
        } else if let Command::PutBucketCors { configuration, .. } = &self.command() {
            let cors = configuration.to_string();
            cors.as_bytes().to_vec()
        } else if let Command::PutBucketPolicy { policy } = &self.command() {
            policy.as_bytes().to_vec()
        } else if let Command::DeleteObjects { data } = &self.command() {
            data.to_string().as_bytes().to_vec()
        } else {
            Vec::new()
        };
        Ok(result)
    }

    fn long_date(&self) -> Result<String, S3Error> {
        Ok(self.datetime().format(LONG_DATETIME)?)
    }

    fn string_to_sign(&self, request: &str) -> Result<String, S3Error> {
        signing::string_to_sign(&self.datetime(), &self.bucket().region(), request)
    }

    fn host_header(&self) -> String {
        authority_of(&self.bucket().host()).to_string()
    }

    #[maybe_async::async_impl]
    async fn presigned(&self) -> Result<String, S3Error> {
        let (expiry, custom_headers, custom_queries) = match self.command() {
            Command::PresignGet {
                expiry_secs,
                custom_queries,
            } => (expiry_secs, None, custom_queries),
            Command::PresignPut {
                expiry_secs,
                custom_headers,
                custom_queries,
            } => (expiry_secs, custom_headers, custom_queries),
            Command::PresignDelete { expiry_secs } => (expiry_secs, None, None),
            _ => unreachable!(),
        };

        let url = self
            .presigned_url_no_sig(expiry, custom_headers.as_ref(), custom_queries.as_ref())
            .await?;

        // Build the URL string preserving the original host (including standard ports)
        // The Url type drops standard ports when converting to string, but we need them
        // for signature validation
        let url_str = if let awsregion::Region::Custom { ref endpoint, .. } = self.bucket().region()
        {
            // Check if we need to preserve a standard port
            if (endpoint.contains(":80") && url.scheme() == "http" && url.port().is_none())
                || (endpoint.contains(":443") && url.scheme() == "https" && url.port().is_none())
            {
                // Rebuild the URL with the original host from the endpoint
                let host = self.bucket().host();
                format!(
                    "{}://{}{}{}",
                    url.scheme(),
                    host,
                    url.path(),
                    url.query().map(|q| format!("?{}", q)).unwrap_or_default()
                )
            } else {
                url.to_string()
            }
        } else {
            url.to_string()
        };

        Ok(format!(
            "{}&X-Amz-Signature={}",
            url_str,
            self.presigned_authorization(custom_headers.as_ref())
                .await?
        ))
    }

    #[maybe_async::sync_impl]
    async fn presigned(&self) -> Result<String, S3Error> {
        let (expiry, custom_headers, custom_queries) = match self.command() {
            Command::PresignGet {
                expiry_secs,
                custom_queries,
            } => (expiry_secs, None, custom_queries),
            Command::PresignPut {
                expiry_secs,
                custom_headers,
                ..
            } => (expiry_secs, custom_headers, None),
            Command::PresignDelete { expiry_secs } => (expiry_secs, None, None),
            _ => unreachable!(),
        };

        let url =
            self.presigned_url_no_sig(expiry, custom_headers.as_ref(), custom_queries.as_ref())?;

        // Build the URL string preserving the original host (including standard ports)
        // The Url type drops standard ports when converting to string, but we need them
        // for signature validation
        let url_str = if let awsregion::Region::Custom { ref endpoint, .. } = self.bucket().region()
        {
            // Check if we need to preserve a standard port
            if (endpoint.contains(":80") && url.scheme() == "http" && url.port().is_none())
                || (endpoint.contains(":443") && url.scheme() == "https" && url.port().is_none())
            {
                // Rebuild the URL with the original host from the endpoint
                let host = self.bucket().host();
                format!(
                    "{}://{}{}{}",
                    url.scheme(),
                    host,
                    url.path(),
                    url.query().map(|q| format!("?{}", q)).unwrap_or_default()
                )
            } else {
                url.to_string()
            }
        } else {
            url.to_string()
        };

        Ok(format!(
            "{}&X-Amz-Signature={}",
            url_str,
            self.presigned_authorization(custom_headers.as_ref())?
        ))
    }

    async fn presigned_authorization(
        &self,
        custom_headers: Option<&HeaderMap>,
    ) -> Result<String, S3Error> {
        let mut headers = HeaderMap::new();
        let host_header = self.host_header();
        headers.insert(HOST, host_header.parse()?);
        if let Some(custom_headers) = custom_headers {
            for (k, v) in custom_headers.iter() {
                headers.insert(k.clone(), v.clone());
            }
        }
        let canonical_request = self.presigned_canonical_request(&headers).await?;
        let string_to_sign = self.string_to_sign(&canonical_request)?;
        let mut hmac = signing::HmacSha256::new_from_slice(&self.signing_key().await?)?;
        hmac.update(string_to_sign.as_bytes());
        let signature = hex::encode(hmac.finalize().into_bytes());
        // let signed_header = signing::signed_header_string(&headers);
        Ok(signature)
    }

    async fn presigned_canonical_request(&self, headers: &HeaderMap) -> Result<String, S3Error> {
        let (expiry, custom_headers, custom_queries) = match self.command() {
            Command::PresignGet {
                expiry_secs,
                custom_queries,
            } => (expiry_secs, None, custom_queries),
            Command::PresignPut {
                expiry_secs,
                custom_headers,
                custom_queries,
            } => (expiry_secs, custom_headers, custom_queries),
            Command::PresignDelete { expiry_secs } => (expiry_secs, None, None),
            _ => unreachable!(),
        };

        signing::canonical_request(
            &self.command().http_verb().to_string(),
            &self
                .presigned_url_no_sig(expiry, custom_headers.as_ref(), custom_queries.as_ref())
                .await?,
            headers,
            "UNSIGNED-PAYLOAD",
        )
    }

    #[maybe_async::async_impl]
    async fn presigned_url_no_sig(
        &self,
        expiry: u32,
        custom_headers: Option<&HeaderMap>,
        custom_queries: Option<&HashMap<String, String>>,
    ) -> Result<Url, S3Error> {
        let bucket = self.bucket();
        let token = if let Some(security_token) = bucket.security_token().await? {
            Some(security_token)
        } else {
            bucket.session_token().await?
        };
        let url = Url::parse(&format!(
            "{}{}{}",
            self.url()?,
            signing::authorization_query_params_no_sig(
                &self.bucket().access_key().await?.unwrap_or_default(),
                &self.datetime(),
                &self.bucket().region(),
                expiry,
                custom_headers,
                token.as_ref()
            )?,
            signing::flatten_queries(custom_queries)?,
        ))?;

        Ok(url)
    }

    #[maybe_async::sync_impl]
    fn presigned_url_no_sig(
        &self,
        expiry: u32,
        custom_headers: Option<&HeaderMap>,
        custom_queries: Option<&HashMap<String, String>>,
    ) -> Result<Url, S3Error> {
        let bucket = self.bucket();
        let token = if let Some(security_token) = bucket.security_token()? {
            Some(security_token)
        } else {
            bucket.session_token()?
        };
        let url = Url::parse(&format!(
            "{}{}{}",
            self.url()?,
            signing::authorization_query_params_no_sig(
                &self.bucket().access_key()?.unwrap_or_default(),
                &self.datetime(),
                &self.bucket().region(),
                expiry,
                custom_headers,
                token.as_ref()
            )?,
            signing::flatten_queries(custom_queries)?,
        ))?;

        Ok(url)
    }

    fn url(&self) -> Result<Url, S3Error> {
        let mut url_str = self.bucket().url();

        if let Command::ListBuckets { .. } = self.command() {
            return Ok(Url::parse(&url_str)?);
        }

        if let Command::CreateBucket { .. } = self.command() {
            return Ok(Url::parse(&url_str)?);
        }

        let path = if self.path().starts_with('/') {
            self.path()[1..].to_string()
        } else {
            self.path()[..].to_string()
        };

        check_dot_segments(&path, self.bucket().resolve_dot_segments)?;

        url_str.push('/');
        url_str.push_str(&signing::uri_encode(&path, false));

        // Append to url_path
        #[allow(clippy::collapsible_match)]
        match self.command() {
            Command::InitiateMultipartUpload { .. } | Command::ListMultipartUploads { .. } => {
                url_str.push_str("?uploads")
            }
            Command::AbortMultipartUpload { upload_id }
            | Command::CompleteMultipartUpload { upload_id, .. } => {
                url_str.push_str("?uploadId=");
                url_str.push_str(&signing::uri_encode(upload_id, true));
            }
            Command::GetObjectTorrent => url_str.push_str("?torrent"),
            Command::PutObject { multipart, .. } => {
                if let Some(multipart) = multipart {
                    url_str.push_str(&multipart.query_string())
                }
            }
            Command::GetBucketLifecycle
            | Command::PutBucketLifecycle { .. }
            | Command::DeleteBucketLifecycle => {
                url_str.push_str("?lifecycle");
            }
            Command::GetBucketCors { .. }
            | Command::PutBucketCors { .. }
            | Command::DeleteBucketCors { .. } => {
                url_str.push_str("?cors");
            }
            Command::GetBucketPolicy
            | Command::PutBucketPolicy { .. }
            | Command::DeleteBucketPolicy => {
                url_str.push_str("?policy");
            }
            Command::GetObjectAttributes { version_id, .. } => {
                if let Some(version_id) = version_id {
                    url_str.push_str("?attributes&versionId=");
                    url_str.push_str(&signing::uri_encode(&version_id, true));
                } else {
                    url_str.push_str("?attributes&versionId=null");
                }
            }
            Command::HeadObject => {}
            Command::DeleteObject => {}
            Command::DeleteObjectTagging => {}
            Command::GetObject => {}
            Command::GetObjectRange { .. } => {}
            Command::GetObjectTagging => {}
            Command::ListObjects { .. } => {}
            Command::ListObjectsV2 { .. } => {}
            Command::GetBucketLocation => {}
            Command::PresignGet { .. } => {}
            Command::PresignPut { .. } => {}
            Command::PresignDelete { .. } => {}
            Command::DeleteBucket => {}
            Command::ListBuckets => {}
            Command::CopyObject { .. } => {}
            Command::PutObjectTagging { .. } => {}
            Command::UploadPart { .. } => {}
            Command::CreateBucket { .. } => {}
            Command::DeleteObjects { .. } => {
                url_str.push_str("?delete");
            }
        }

        let mut url = Url::parse(&url_str)?;

        for (key, value) in &self.bucket().extra_query {
            url.query_pairs_mut().append_pair(key, value);
        }

        if let Command::ListObjectsV2 {
            prefix,
            delimiter,
            continuation_token,
            start_after,
            max_keys,
        } = self.command().clone()
        {
            let mut query_pairs = url.query_pairs_mut();
            delimiter.map(|d| query_pairs.append_pair("delimiter", &d));

            query_pairs.append_pair("prefix", &prefix);
            query_pairs.append_pair("list-type", "2");
            if let Some(token) = continuation_token {
                query_pairs.append_pair("continuation-token", &token);
            }
            if let Some(start_after) = start_after {
                query_pairs.append_pair("start-after", &start_after);
            }
            if let Some(max_keys) = max_keys {
                query_pairs.append_pair("max-keys", &max_keys.to_string());
            }
        }

        if let Command::ListObjects {
            prefix,
            delimiter,
            marker,
            max_keys,
        } = self.command().clone()
        {
            let mut query_pairs = url.query_pairs_mut();
            delimiter.map(|d| query_pairs.append_pair("delimiter", &d));

            query_pairs.append_pair("prefix", &prefix);
            if let Some(marker) = marker {
                query_pairs.append_pair("marker", &marker);
            }
            if let Some(max_keys) = max_keys {
                query_pairs.append_pair("max-keys", &max_keys.to_string());
            }
        }

        match self.command() {
            Command::ListMultipartUploads {
                prefix,
                delimiter,
                key_marker,
                upload_id_marker,
                max_uploads,
            } => {
                let existing_query_len = url.query().map_or(0, str::len);
                let mut query_pairs = url.query_pairs_mut();
                delimiter.map(|d| query_pairs.append_pair("delimiter", d));
                if let Some(prefix) = prefix {
                    query_pairs.append_pair("prefix", prefix);
                }
                if let Some(key_marker) = key_marker {
                    query_pairs.append_pair("key-marker", &key_marker);
                }
                if let Some(upload_id_marker) = upload_id_marker {
                    query_pairs.append_pair("upload-id-marker", &upload_id_marker);
                }
                if let Some(max_uploads) = max_uploads {
                    query_pairs.append_pair("max-uploads", max_uploads.to_string().as_str());
                }
                let url = query_pairs.finish();
                let (existing_query, appended_query) =
                    url.query().unwrap_or_default().split_at(existing_query_len);
                if appended_query.contains('+') {
                    let query = format!("{existing_query}{}", appended_query.replace('+', "%20"));
                    url.set_query(Some(&query));
                }
            }
            Command::PutObjectTagging { .. }
            | Command::GetObjectTagging
            | Command::DeleteObjectTagging => {
                url.query_pairs_mut().append_pair("tagging", "");
            }
            _ => {}
        }

        Ok(url)
    }

    fn canonical_request(&self, headers: &HeaderMap) -> Result<String, S3Error> {
        signing::canonical_request(
            &self.command().http_verb().to_string(),
            &self.url()?,
            headers,
            &self.command().sha256()?,
        )
    }

    #[maybe_async::maybe_async]
    async fn authorization(&self, headers: &HeaderMap) -> Result<String, S3Error> {
        let canonical_request = self.canonical_request(headers)?;
        let string_to_sign = self.string_to_sign(&canonical_request)?;
        let mut hmac = signing::HmacSha256::new_from_slice(&self.signing_key().await?)?;
        hmac.update(string_to_sign.as_bytes());
        let signature = hex::encode(hmac.finalize().into_bytes());
        let signed_header = signing::signed_header_string(headers);
        signing::authorization_header(
            &self
                .bucket()
                .access_key()
                .await?
                .expect("No access_key provided"),
            &self.datetime(),
            &self.bucket().region(),
            &signed_header,
            &signature,
        )
    }

    #[maybe_async::maybe_async]
    async fn headers(&self) -> Result<HeaderMap, S3Error> {
        // Generate this once, but it's used in more than one place.
        let sha256 = self.command().sha256()?;

        // Start with extra_headers, that way our headers replace anything with
        // the same name.

        let mut headers = HeaderMap::new();

        for (k, v) in self.bucket().extra_headers.iter() {
            if k.as_str().starts_with("x-amz-meta-") {
                // metadata is invalid on any multipart command other than initiate
                match self.command() {
                    Command::UploadPart { .. }
                    | Command::AbortMultipartUpload { .. }
                    | Command::CompleteMultipartUpload { .. }
                    | Command::PutObject {
                        multipart: Some(_), ..
                    } => continue,
                    _ => (),
                }
            }
            headers.insert(k.clone(), v.clone());
        }

        // Append custom headers for PUT request if any
        if let Command::PutObject { custom_headers, .. } = self.command()
            && let Some(custom_headers) = custom_headers
        {
            for (k, v) in custom_headers.iter() {
                headers.insert(k.clone(), v.clone());
            }
        }

        let host_header = self.host_header();

        headers.insert(HOST, host_header.parse()?);

        if let Command::CopyObject { from } = self.command() {
            headers.insert(HeaderName::from_static("x-amz-copy-source"), from.parse()?);
        } else if !matches!(
            self.command().http_verb(),
            crate::command::HttpMethod::Get
                | crate::command::HttpMethod::Head
                | crate::command::HttpMethod::Delete
        ) {
            headers.insert(
                CONTENT_LENGTH,
                self.command().content_length()?.to_string().parse()?,
            );
            headers.insert(CONTENT_TYPE, self.command().content_type().parse()?);
        }
        headers.insert(
            HeaderName::from_static("x-amz-content-sha256"),
            sha256.parse()?,
        );
        headers.insert(
            HeaderName::from_static("x-amz-date"),
            self.long_date()?.parse()?,
        );

        if let Some(session_token) = self.bucket().session_token().await? {
            headers.insert(
                HeaderName::from_static("x-amz-security-token"),
                session_token.parse()?,
            );
        } else if let Some(security_token) = self.bucket().security_token().await? {
            headers.insert(
                HeaderName::from_static("x-amz-security-token"),
                security_token.parse()?,
            );
        }

        if let Command::PutObjectTagging { tags } = self.command() {
            let digest = md5::compute(tags);
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        } else if let Command::PutObject { content, .. } = self.command() {
            let digest = md5::compute(content);
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        } else if let Command::UploadPart { content, .. } = self.command() {
            let digest = md5::compute(content);
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        } else if let Command::GetObject {} = self.command() {
            headers.insert(ACCEPT, "application/octet-stream".to_string().parse()?);
        // headers.insert(header::ACCEPT_CHARSET, HeaderValue::from_str("UTF-8")?);
        } else if let Command::GetObjectRange { start, end } = self.command() {
            headers.insert(ACCEPT, "application/octet-stream".to_string().parse()?);

            let mut range = format!("bytes={}-", start);

            if let Some(end) = end {
                range.push_str(&end.to_string());
            }

            headers.insert(RANGE, range.parse()?);
        } else if let Command::CreateBucket { ref config } = self.command() {
            config.add_headers(&mut headers)?;
        } else if let Command::PutBucketLifecycle { ref configuration } = self.command() {
            let digest = md5::compute(to_string(configuration)?.as_bytes());
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        } else if let Command::PutBucketCors {
            expected_bucket_owner,
            configuration,
            ..
        } = self.command()
        {
            let digest = md5::compute(configuration.to_string().as_bytes());
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);

            headers.insert(
                HeaderName::from_static("x-amz-expected-bucket-owner"),
                expected_bucket_owner.parse()?,
            );
        } else if let Command::PutBucketPolicy { policy } = self.command() {
            let digest = md5::compute(policy.as_bytes());
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        } else if let Command::GetBucketCors {
            expected_bucket_owner,
        } = self.command()
        {
            headers.insert(
                HeaderName::from_static("x-amz-expected-bucket-owner"),
                expected_bucket_owner.parse()?,
            );
        } else if let Command::DeleteBucketCors {
            expected_bucket_owner,
        } = self.command()
        {
            headers.insert(
                HeaderName::from_static("x-amz-expected-bucket-owner"),
                expected_bucket_owner.parse()?,
            );
        } else if let Command::GetObjectAttributes {
            expected_bucket_owner,
            ..
        } = self.command()
        {
            headers.insert(
                HeaderName::from_static("x-amz-expected-bucket-owner"),
                expected_bucket_owner.parse()?,
            );
            headers.insert(
                HeaderName::from_static("x-amz-object-attributes"),
                "ETag".parse()?,
            );
        } else if let Command::DeleteObjects { ref data } = self.command() {
            let body = data.to_string();
            let digest = md5::compute(body.as_bytes());
            let hash = general_purpose::STANDARD.encode(digest.as_ref());
            headers.insert(HeaderName::from_static("content-md5"), hash.parse()?);
        }

        // This must be last, as it signs the other headers, omitted if no secret key is provided
        if self.bucket().secret_key().await?.is_some() {
            let authorization = self.authorization(&headers).await?;
            headers.insert(AUTHORIZATION, authorization.parse()?);
        }

        // The format of RFC2822 is somewhat malleable, so including it in
        // signed headers can cause signature mismatches. We do include the
        // X-Amz-Date header, so requests are still properly limited to a date
        // range and can't be used again e.g. reply attacks. Adding this header
        // after the generation of the Authorization header leaves it out of
        // the signed headers.
        headers.insert(DATE, self.datetime().format(&Rfc2822)?.parse()?);

        Ok(headers)
    }
}

#[cfg(all(test, feature = "with-tokio"))]
mod tests {
    use super::*;
    use bytes::Bytes;
    use futures_util::stream;
    use tokio::io::AsyncReadExt;

    #[test]
    fn test_authority_of_keeps_a_plain_host() {
        assert_eq!(
            authority_of("s3.eu-central-1.amazonaws.com"),
            "s3.eu-central-1.amazonaws.com"
        );
        assert_eq!(authority_of("127.0.0.1:9000"), "127.0.0.1:9000");
    }

    #[test]
    fn test_authority_of_drops_an_endpoint_path() {
        assert_eq!(
            authority_of("project.supabase.co/storage/v1/s3"),
            "project.supabase.co"
        );
        assert_eq!(
            authority_of("127.0.0.1:54321/storage/v1/s3"),
            "127.0.0.1:54321"
        );
    }

    #[tokio::test]
    async fn test_async_read_implementation() {
        // Create a mock stream with test data
        let chunks = vec![
            Ok(Bytes::from("Hello, ")),
            Ok(Bytes::from("World!")),
            Ok(Bytes::from(" This is a test.")),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        // Read all data using AsyncRead
        let mut buffer = Vec::new();
        response_stream.read_to_end(&mut buffer).await.unwrap();

        assert_eq!(buffer, b"Hello, World! This is a test.");
    }

    #[tokio::test]
    async fn test_async_read_with_small_buffer_preserves_large_chunk() {
        let expected = b"This is a much longer string that won't fit in a small buffer";
        let chunks = vec![Ok(Bytes::copy_from_slice(expected))];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        let mut output = Vec::new();
        let mut buffer = [0u8; 10];

        loop {
            let n = response_stream.read(&mut buffer).await.unwrap();
            if n == 0 {
                break;
            }
            output.extend_from_slice(&buffer[..n]);
        }

        assert_eq!(output, expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_async_read_large_stream_has_bounded_buffering() {
        const CHUNK_SIZE: usize = 64 * 1024;
        const CHUNK_COUNT: usize = 4_800;
        tokio::spawn(async move {
            let chunks =
                (0..CHUNK_COUNT).map(|index| Ok(Bytes::from(vec![index as u8; CHUNK_SIZE])));
            let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
            let mut buffer = [0u8; 4 * 1024];
            let mut total = 0usize;

            loop {
                let n = response_stream.read(&mut buffer).await.unwrap();
                if n == 0 {
                    break;
                }
                let expected = (total / CHUNK_SIZE) as u8;
                assert!(buffer[..n].iter().all(|byte| *byte == expected));
                total += n;
            }

            assert_eq!(total, CHUNK_SIZE * CHUNK_COUNT);
            drop(response_stream);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_async_read_drop_after_many_partial_reads_is_bounded() {
        const READS: usize = 10_000;
        tokio::spawn(async move {
            let chunk = Bytes::from(vec![7u8; 64 * 1024]);
            let chunks = (0..700).map(move |_| Ok(chunk.clone()));
            let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
            let mut buffer = [0u8; 4 * 1024];

            for _ in 0..READS {
                assert_eq!(
                    response_stream.read(&mut buffer).await.unwrap(),
                    buffer.len()
                );
            }
            drop(response_stream);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_async_read_and_byte_stream_access_preserve_sequence() {
        let chunks = vec![
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"abcdef")),
            Ok(Bytes::from_static(b"ghi")),
        ];
        let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
        let mut empty = [];
        assert_eq!(response_stream.read(&mut empty).await.unwrap(), 0);

        let mut buffer = [0u8; 2];
        assert_eq!(response_stream.read(&mut buffer).await.unwrap(), 2);
        assert_eq!(&buffer, b"ab");
        let chunk = futures_util::StreamExt::next(response_stream.bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk.as_ref(), b"cdef");
        let chunk = futures_util::StreamExt::next(response_stream.bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk.as_ref(), b"ghi");
        assert_eq!(response_stream.read(&mut buffer).await.unwrap(), 0);

        let chunks = vec![
            Ok(Bytes::from_static(b"first")),
            Ok(Bytes::from_static(b"second")),
        ];
        let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
        let chunk = futures_util::StreamExt::next(response_stream.bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk.as_ref(), b"first");
        let mut remaining = Vec::new();
        response_stream.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b"second");
    }

    #[tokio::test]
    async fn test_async_read_handles_pending_stream() {
        let mut yielded_pending = false;
        let mut yielded_chunk = false;
        let body = stream::poll_fn(move |cx| {
            if !yielded_pending {
                yielded_pending = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            } else if !yielded_chunk {
                yielded_chunk = true;
                std::task::Poll::Ready(Some(Ok(Bytes::from_static(b"after pending"))))
            } else {
                std::task::Poll::Ready(None)
            }
        });
        let mut response_stream = ResponseDataStream::new(Box::pin(body), 200);
        let mut output = Vec::new();
        response_stream.read_to_end(&mut output).await.unwrap();
        assert_eq!(output, b"after pending");
    }

    #[tokio::test]
    async fn test_async_read_with_error() {
        use crate::error::S3Error;

        // Create a stream that returns an error
        let chunks: Vec<Result<Bytes, S3Error>> = vec![
            Ok(Bytes::from("Some data")),
            Err(S3Error::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "Test error",
            ))),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        // First read should succeed
        let mut buffer = [0u8; 4];
        let n = response_stream.read(&mut buffer).await.unwrap();
        assert_eq!(n, 4);
        assert_eq!(&buffer[..n], b"Some");

        let chunk = futures_util::StreamExt::next(response_stream.bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk.as_ref(), b" data");

        // Second read should fail with an error
        let result = response_stream.read(&mut buffer).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_async_read_copy() {
        // Test using tokio::io::copy which is a common use case
        let chunks = vec![
            Ok(Bytes::from("First chunk\n")),
            Ok(Bytes::from("Second chunk\n")),
            Ok(Bytes::from("Third chunk\n")),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        let mut output = Vec::new();
        tokio::io::copy(&mut response_stream, &mut output)
            .await
            .unwrap();

        assert_eq!(output, b"First chunk\nSecond chunk\nThird chunk\n");
    }
}

#[cfg(all(test, feature = "with-async-std"))]
mod async_std_tests {
    use super::*;
    use async_std::io::ReadExt;
    use bytes::Bytes;
    use futures_util::stream;

    #[async_std::test]
    async fn test_async_read_implementation() {
        // Create a mock stream with test data
        let chunks = vec![
            Ok(Bytes::from("Hello, ")),
            Ok(Bytes::from("World!")),
            Ok(Bytes::from(" This is a test.")),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        // Read all data using AsyncRead
        let mut buffer = Vec::new();
        response_stream.read_to_end(&mut buffer).await.unwrap();

        assert_eq!(buffer, b"Hello, World! This is a test.");
    }

    #[async_std::test]
    async fn test_async_read_with_small_buffer_preserves_large_chunk() {
        let expected = b"This is a much longer string that won't fit in a small buffer";
        let chunks = vec![Ok(Bytes::copy_from_slice(expected))];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        let mut output = Vec::new();
        let mut buffer = [0u8; 10];

        loop {
            let n = response_stream.read(&mut buffer).await.unwrap();
            if n == 0 {
                break;
            }
            output.extend_from_slice(&buffer[..n]);
        }

        assert_eq!(output, expected);
    }

    #[test]
    fn test_async_read_large_stream_has_bounded_buffering() {
        const CHUNK_SIZE: usize = 64 * 1024;
        const CHUNK_COUNT: usize = 4_800;
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                async_std::task::block_on(async {
                    let chunks = (0..CHUNK_COUNT)
                        .map(|index| Ok(Bytes::from(vec![index as u8; CHUNK_SIZE])));
                    let mut response_stream =
                        ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
                    let mut buffer = [0u8; 4 * 1024];
                    let mut total = 0usize;

                    loop {
                        let n = response_stream.read(&mut buffer).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        let expected = (total / CHUNK_SIZE) as u8;
                        assert!(buffer[..n].iter().all(|byte| *byte == expected));
                        total += n;
                    }

                    assert_eq!(total, CHUNK_SIZE * CHUNK_COUNT);
                    drop(response_stream);
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_async_read_drop_after_many_partial_reads_is_bounded() {
        const READS: usize = 10_000;
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                async_std::task::block_on(async {
                    let chunk = Bytes::from(vec![7u8; 64 * 1024]);
                    let chunks = (0..700).map(move |_| Ok(chunk.clone()));
                    let mut response_stream =
                        ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
                    let mut buffer = [0u8; 4 * 1024];

                    for _ in 0..READS {
                        assert_eq!(
                            response_stream.read(&mut buffer).await.unwrap(),
                            buffer.len()
                        );
                    }
                    drop(response_stream);
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[async_std::test]
    async fn test_async_read_and_byte_stream_access_preserve_sequence() {
        let chunks = vec![
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"abcdef")),
            Ok(Bytes::from_static(b"ghi")),
        ];
        let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
        let mut empty = [];
        assert_eq!(response_stream.read(&mut empty).await.unwrap(), 0);

        let mut buffer = [0u8; 2];
        assert_eq!(response_stream.read(&mut buffer).await.unwrap(), 2);
        assert_eq!(&buffer, b"ab");
        assert_eq!(
            futures_util::StreamExt::next(ResponseDataStream::bytes(&mut response_stream))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"cdef"
        );
        assert_eq!(
            futures_util::StreamExt::next(ResponseDataStream::bytes(&mut response_stream))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"ghi"
        );
        assert_eq!(response_stream.read(&mut buffer).await.unwrap(), 0);

        let chunks = vec![
            Ok(Bytes::from_static(b"first")),
            Ok(Bytes::from_static(b"second")),
        ];
        let mut response_stream = ResponseDataStream::new(Box::pin(stream::iter(chunks)), 200);
        assert_eq!(
            futures_util::StreamExt::next(ResponseDataStream::bytes(&mut response_stream))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"first"
        );
        let mut remaining = Vec::new();
        response_stream.read_to_end(&mut remaining).await.unwrap();
        assert_eq!(remaining, b"second");
    }

    #[async_std::test]
    async fn test_async_read_handles_pending_stream() {
        let mut yielded_pending = false;
        let mut yielded_chunk = false;
        let body = stream::poll_fn(move |cx| {
            if !yielded_pending {
                yielded_pending = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            } else if !yielded_chunk {
                yielded_chunk = true;
                std::task::Poll::Ready(Some(Ok(Bytes::from_static(b"after pending"))))
            } else {
                std::task::Poll::Ready(None)
            }
        });
        let mut response_stream = ResponseDataStream::new(Box::pin(body), 200);
        let mut output = Vec::new();
        response_stream.read_to_end(&mut output).await.unwrap();
        assert_eq!(output, b"after pending");
    }

    #[async_std::test]
    async fn test_async_read_with_error() {
        use crate::error::S3Error;

        // Create a stream that returns an error
        let chunks: Vec<Result<Bytes, S3Error>> = vec![
            Ok(Bytes::from("Some data")),
            Err(S3Error::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                "Test error",
            ))),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        // First read should succeed
        let mut buffer = [0u8; 4];
        let n = response_stream.read(&mut buffer).await.unwrap();
        assert_eq!(n, 4);
        assert_eq!(&buffer[..n], b"Some");

        assert_eq!(
            futures_util::StreamExt::next(ResponseDataStream::bytes(&mut response_stream))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b" data"
        );

        // Second read should fail with an error
        let result = response_stream.read(&mut buffer).await;
        assert!(result.is_err());
    }

    #[async_std::test]
    async fn test_async_read_copy() {
        // Test using async_std::io::copy which is a common use case
        let chunks = vec![
            Ok(Bytes::from("First chunk\n")),
            Ok(Bytes::from("Second chunk\n")),
            Ok(Bytes::from("Third chunk\n")),
        ];

        let stream = stream::iter(chunks);
        let data_stream: DataStream = Box::pin(stream);

        let mut response_stream = ResponseDataStream::new(data_stream, 200);

        let mut output = Vec::new();
        async_std::io::copy(&mut response_stream, &mut output)
            .await
            .unwrap();

        assert_eq!(output, b"First chunk\nSecond chunk\nThird chunk\n");
    }
}
