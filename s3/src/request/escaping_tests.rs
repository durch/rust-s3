//! Caller-supplied values must stay inside their own XML element or query parameter.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;

use crate::bucket::Bucket;
use crate::bucket_ops::BucketConfiguration;
use crate::creds::Credentials;
use crate::region::Region;
use crate::serde_types::Part;

struct Captured {
    target: String,
    body: String,
}

/// Accept one request on a fresh loopback port and return what was sent.
fn capture_one() -> (Bucket, JoinHandle<Captured>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = Vec::new();
        let mut buffer = [0; 4096];
        let (head, body_start, length) = loop {
            let read = stream.read(&mut buffer).unwrap();
            assert_ne!(read, 0, "connection closed before the headers ended");
            request.extend_from_slice(&buffer[..read]);
            if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8(request[..end].to_vec()).unwrap();
                let length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, value)| value.trim().parse::<usize>().unwrap());
                break (head, end + 4, length);
            }
        };
        while request.len() < body_start + length {
            let read = stream.read(&mut buffer).unwrap();
            assert_ne!(read, 0, "connection closed before the body ended");
            request.extend_from_slice(&buffer[..read]);
        }
        let response =
            "<CompleteMultipartUploadResult><ETag>e</ETag></CompleteMultipartUploadResult>";
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
            response.len()
        )
        .unwrap();
        Captured {
            target: head.split(' ').nth(1).unwrap().to_owned(),
            body: String::from_utf8(request[body_start..].to_vec()).unwrap(),
        }
    });
    let bucket = Bucket::new(
        "bucket",
        Region::Custom {
            region: "us-east-1".to_owned(),
            endpoint,
        },
        Credentials::new(Some("test-key"), Some("test-secret"), None, None, None).unwrap(),
    )
    .unwrap()
    .with_path_style();
    (*bucket, server)
}

#[maybe_async::test(
    feature = "sync",
    async(all(not(feature = "sync"), feature = "with-tokio"), tokio::test),
    async(
        all(not(feature = "sync"), feature = "with-async-std"),
        async_std::test
    )
)]
async fn escaping_keeps_etag_in_its_part() {
    for (etag, sent) in [
        // Servers return quoted ETags. Those must go back unchanged.
        ("\"abc-1\"", "\"abc-1\""),
        (
            "abc</ETag></Part><Part><PartNumber>2</PartNumber><ETag>def",
            "abc&lt;/ETag&gt;&lt;/Part&gt;&lt;Part&gt;&lt;PartNumber&gt;2&lt;/PartNumber&gt;&lt;ETag&gt;def",
        ),
        ("a&b", "a&amp;b"),
    ] {
        let (bucket, server) = capture_one();
        let parts = vec![Part {
            part_number: 1,
            etag: etag.to_owned(),
        }];
        bucket
            .complete_multipart_upload("key", "upload-id", parts)
            .await
            .unwrap();
        assert_eq!(
            server.join().unwrap().body,
            format!(
                "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{sent}</ETag></Part></CompleteMultipartUpload>"
            )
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
async fn escaping_keeps_tag_key_and_value_in_their_tag() {
    let (bucket, server) = capture_one();
    bucket
        .put_object_tagging(
            "key",
            &[
                ("team", "it's \"R+D\""),
                ("a</Key><Key>b", "c</Value></Tag><Tag><Key>d"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        server.join().unwrap().body,
        "<Tagging><TagSet>\
         <Tag><Key>team</Key><Value>it's \"R+D\"</Value></Tag>\
         <Tag><Key>a&lt;/Key&gt;&lt;Key&gt;b</Key>\
         <Value>c&lt;/Value&gt;&lt;/Tag&gt;&lt;Tag&gt;&lt;Key&gt;d</Value></Tag>\
         </TagSet></Tagging>"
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
async fn escaping_keeps_ids_in_their_query_parameter() {
    let id = "a+b/c=&versionId=other#d%26 e";
    let encoded = "a%2Bb%2Fc%3D%26versionId%3Dother%23d%2526%20e";

    let (bucket, server) = capture_one();
    bucket.abort_upload("key", id).await.unwrap();
    assert_eq!(
        server.join().unwrap().target,
        format!("/bucket/key?uploadId={encoded}")
    );

    let (bucket, server) = capture_one();
    let parts = vec![Part {
        part_number: 1,
        etag: "abc".to_owned(),
    }];
    bucket
        .complete_multipart_upload("key", id, parts)
        .await
        .unwrap();
    assert_eq!(
        server.join().unwrap().target,
        format!("/bucket/key?uploadId={encoded}")
    );

    let (bucket, server) = capture_one();
    bucket
        .put_multipart_chunk(b"part".as_slice().into(), "key", 7, id, "text/plain")
        .await
        .unwrap();
    assert_eq!(
        server.join().unwrap().target,
        format!("/bucket/key?partNumber=7&uploadId={encoded}")
    );

    let (bucket, server) = capture_one();
    // The canned response is not an attributes document. Only the request matters.
    let _ = bucket
        .get_object_attributes("key", "123456789012", Some(id.to_owned()))
        .await;
    assert_eq!(
        server.join().unwrap().target,
        format!("/bucket/key?attributes&versionId={encoded}")
    );
}

#[test]
fn escaping_keeps_region_in_location_constraint() {
    let mut config = BucketConfiguration::default();
    config.set_location_constraint(Region::Custom {
        region: "a</LocationConstraint><b>&".to_owned(),
        endpoint: "https://s3.example".to_owned(),
    });
    assert_eq!(
        config.location_constraint_payload().unwrap(),
        "<CreateBucketConfiguration><LocationConstraint>a&lt;/LocationConstraint&gt;&lt;b&gt;&amp;</LocationConstraint></CreateBucketConfiguration>"
    );
}
