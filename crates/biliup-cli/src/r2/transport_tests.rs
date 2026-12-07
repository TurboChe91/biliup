use super::{Client, Credentials, ObjectIdentity};
use bytes::Bytes;
use ring::hmac;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const ACCESS_KEY: &str = "example-access-key";
const SECRET_KEY: &str = "example-secret-key";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

struct Request {
    line: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

fn read_request(stream: &TcpStream) -> Request {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        assert_ne!(reader.read_line(&mut header).unwrap(), 0);
        if header == "\r\n" {
            break;
        }
        let (name, value) = header.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let length = headers
        .get("content-length")
        .map_or(0, |n| n.parse().unwrap());
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    Request {
        line: line.trim_end().to_owned(),
        headers,
        body,
    }
}

fn server(response: impl FnOnce(&mut TcpStream) + Send + 'static) -> (Client, JoinHandle<Request>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let client = Client::new(&endpoint, "clips", credentials()).unwrap();
    let handle = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("test server failed to accept request: {e}"),
            }
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let request = read_request(&stream);
        response(&mut stream);
        request
    });
    (client, handle)
}

fn reply(status: u16, headers: &'static str, body: &'static str) -> (Client, JoinHandle<Request>) {
    server(move |stream| {
        write!(stream, "HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}", body.len()).unwrap();
    })
}

fn credentials() -> Credentials {
    Credentials::new(ACCESS_KEY.to_owned(), SECRET_KEY.to_owned())
}

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        task_id: "task-7".into(),
        source_version: "v1-4-1234".into(),
    }
}

fn verify_signature(
    request: &Request,
    canonical_request: &str,
    signed_headers: &str,
    timestamp: &str,
) {
    let date = &timestamp[..8];
    let scope = format!("{date}/auto/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{:x}",
        Sha256::digest(canonical_request)
    );
    let initial = format!("AWS4{SECRET_KEY}");
    let signature = [date, "auto", "s3", "aws4_request", &string_to_sign]
        .iter()
        .fold(initial.into_bytes(), |key, value| {
            hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), value.as_bytes())
                .as_ref()
                .to_vec()
        });
    let signature: String = signature.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(
        request.headers["authorization"],
        format!(
            "AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
        )
    );
}

#[tokio::test]
async fn create_multipart_signs_encoded_key_and_identity() {
    let (client, request) = reply(
        200,
        "",
        r#"<?xml version="1.0"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>clips</Bucket><Key>直播</Key><UploadId>part+id&amp;more/==</UploadId></InitiateMultipartUploadResult>"#,
    );
    let id = client
        .create_multipart("直播//a b#+%?.mp4", &identity(), "video/mp4")
        .await
        .unwrap();
    assert_eq!(id, "part+id&more/==");
    let request = request.join().unwrap();
    let uri = "/clips/%E7%9B%B4%E6%92%AD//a%20b%23%2B%25%3F.mp4";
    assert_eq!(request.line, format!("POST {uri}?uploads= HTTP/1.1"));
    assert!(request.body.is_empty());
    assert_eq!(request.headers["x-amz-meta-task-id"], "task-7");
    assert_eq!(request.headers["x-amz-meta-source-version"], "v1-4-1234");
    assert_eq!(request.headers["content-type"], "video/mp4");
    assert_eq!(request.headers["x-amz-content-sha256"], EMPTY_SHA256);
    let timestamp = &request.headers["x-amz-date"];
    let host = &request.headers["host"];
    let signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-source-version;x-amz-meta-task-id";
    let canonical = format!(
        "POST\n{uri}\nuploads=\ncontent-type:video/mp4\nhost:{host}\nx-amz-content-sha256:{EMPTY_SHA256}\nx-amz-date:{timestamp}\nx-amz-meta-source-version:v1-4-1234\nx-amz-meta-task-id:task-7\n\n{signed_headers}\n{EMPTY_SHA256}"
    );
    verify_signature(&request, &canonical, signed_headers, timestamp);
}

#[tokio::test]
async fn upload_part_sends_exact_bytes_and_signs_sorted_query() {
    let (client, request) = reply(200, "ETag: \"server-etag\"\r\n", "");
    let etag = client
        .upload_part("file", "part+id&more/==", 7, Bytes::from_static(b"abc"))
        .await
        .unwrap();
    assert_eq!(etag, "\"server-etag\"");
    let request = request.join().unwrap();
    let query = "partNumber=7&uploadId=part%2Bid%26more%2F%3D%3D";
    assert_eq!(request.line, format!("PUT /clips/file?{query} HTTP/1.1"));
    assert_eq!(request.body, b"abc");
    let digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    assert_eq!(request.headers["x-amz-content-sha256"], digest);
    let timestamp = &request.headers["x-amz-date"];
    let host = &request.headers["host"];
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical = format!(
        "PUT\n/clips/file\n{query}\nhost:{host}\nx-amz-content-sha256:{digest}\nx-amz-date:{timestamp}\n\n{signed_headers}\n{digest}"
    );
    verify_signature(&request, &canonical, signed_headers, timestamp);
}

#[tokio::test]
async fn head_matches_both_metadata_fields_and_exact_length() {
    let cases = [
        ("task-7", "v1-4-1234", 4, true),
        ("task-8", "v1-4-1234", 4, false),
        ("task-7", "v1-4-1235", 4, false),
        ("task-7", "v1-4-1234", 5, false),
    ];
    for (task, version, length, expected) in cases {
        let (client, request) = server(move |stream| {
            write!(stream, "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {length}\r\nx-amz-meta-task-id: {task}\r\nx-amz-meta-source-version: {version}\r\n\r\n").unwrap();
        });
        assert_eq!(client.head("file", &identity(), 4).await.unwrap(), expected);
        assert_eq!(request.join().unwrap().line, "HEAD /clips/file HTTP/1.1");
    }
    let (client, request) = reply(404, "", "");
    assert!(!client.head("file", &identity(), 4).await.unwrap());
    request.join().unwrap();
}

#[tokio::test]
async fn head_rejects_conflicting_metadata() {
    let (client, request) = reply(
        200,
        "x-amz-meta-task-id: task-7\r\nx-amz-meta-task-id: task-8\r\nx-amz-meta-source-version: v1-4-1234\r\n",
        "",
    );
    assert!(!client.head("file", &identity(), 0).await.unwrap());
    request.join().unwrap();
}

#[tokio::test]
async fn complete_multipart_encodes_etag_in_xml() {
    let (client, request) = reply(
        200,
        "",
        "<CompleteMultipartUploadResult><ETag>\"completed\"</ETag></CompleteMultipartUploadResult>",
    );
    client
        .complete_multipart(
            "file",
            "session",
            &[(1, "\"tag<&\"".into()), (2, "part-two".into())],
        )
        .await
        .unwrap();
    let request = request.join().unwrap();
    assert_eq!(request.line, "POST /clips/file?uploadId=session HTTP/1.1");
    assert_eq!(request.headers["content-type"], "application/xml");
    let body = String::from_utf8(request.body)
        .unwrap()
        .replace("&quot;", "\"");
    assert_eq!(
        body,
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"tag&lt;&amp;\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>part-two</ETag></Part></CompleteMultipartUpload>"
    );
}

#[tokio::test]
async fn complete_multipart_detects_embedded_error_without_leaking_response() {
    for (code, retryable) in [("SlowDown", true), ("InvalidPart", false)] {
        let (client, request) = server(move |stream| {
            let body = format!(
                "\r\n <Error><Code>{code}</Code><Message>private-remote-message</Message></Error>"
            );
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let error = client
            .complete_multipart("file", "private-upload-id", &[(1, "etag".into())])
            .await
            .unwrap_err();
        assert_eq!(error.is_retryable(), retryable);
        let report = format!("{error} {error:?}");
        for secret in [
            "private-remote-message",
            "private-upload-id",
            ACCESS_KEY,
            SECRET_KEY,
        ] {
            assert!(!report.contains(secret));
        }
        request.join().unwrap();
    }
}

#[tokio::test]
async fn complete_multipart_rejects_truncated_xml() {
    let (client, request) = reply(
        200,
        "",
        "<CompleteMultipartUploadResult><ETag>part-two</ETag>",
    );
    let error = client
        .complete_multipart("file", "session", &[(1, "etag".into())])
        .await
        .unwrap_err();
    assert!(!error.is_retryable());
    request.join().unwrap();
}

#[tokio::test]
async fn abort_multipart_accepts_absent_upload() {
    for (status, body) in [
        (204, ""),
        (404, ""),
        (400, "<Error><Code>NoSuchUpload</Code></Error>"),
    ] {
        let (client, request) = reply(status, "", body);
        client.abort_multipart("file", "gone").await.unwrap();
        assert_eq!(
            request.join().unwrap().line,
            "DELETE /clips/file?uploadId=gone HTTP/1.1"
        );
    }
}

#[tokio::test]
async fn put_empty_sends_empty_body_and_identity() {
    let (client, request) = reply(200, "", "");
    client
        .put_empty("empty", &identity(), "application/octet-stream")
        .await
        .unwrap();
    let request = request.join().unwrap();
    assert_eq!(request.line, "PUT /clips/empty HTTP/1.1");
    assert_eq!(request.headers["content-type"], "application/octet-stream");
    assert_eq!(request.headers["x-amz-content-sha256"], EMPTY_SHA256);
    assert_eq!(request.headers["x-amz-meta-task-id"], "task-7");
    assert_eq!(request.headers["x-amz-meta-source-version"], "v1-4-1234");
    assert!(request.body.is_empty());
}

#[tokio::test]
async fn http_errors_classify_retry_and_never_follow_redirect() {
    for (status, retryable) in [
        (307, false),
        (403, false),
        (408, true),
        (429, true),
        (503, true),
    ] {
        let (client, request) = reply(
            status,
            "Location: http://127.0.0.1:1/?private-query\r\n",
            "private-remote-body",
        );
        let error = client
            .put_empty("empty", &identity(), "application/octet-stream")
            .await
            .unwrap_err();
        assert_eq!(error.is_retryable(), retryable);
        let report = format!("{error} {error:?}");
        assert!(!report.contains("private-query"));
        assert!(!report.contains("private-remote-body"));
        request.join().unwrap();
    }
}

#[tokio::test]
async fn transport_retries_disconnected_peer() {
    let (client, request) = server(|_| {});
    let error = client
        .put_empty("empty", &identity(), "application/octet-stream")
        .await
        .unwrap_err();
    assert!(error.is_retryable());
    request.join().unwrap();
}

#[tokio::test]
async fn create_multipart_rejects_oversize_chunked_response() {
    let (client, request) = server(|stream| {
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .unwrap();
        let chunk = " ".repeat(1 << 17);
        for _ in 0..8 {
            write!(stream, "{:x}\r\n{chunk}\r\n", chunk.len()).unwrap();
        }
        let body = "<InitiateMultipartUploadResult><UploadId>late</UploadId></InitiateMultipartUploadResult>";
        let _ = write!(stream, "{:x}\r\n{body}\r\n0\r\n\r\n", body.len());
    });
    let error = client
        .create_multipart("file", &identity(), "video/mp4")
        .await
        .unwrap_err();
    assert!(!error.is_retryable());
    request.join().unwrap();
}

#[tokio::test]
async fn configuration_errors_and_debug_output_redact_secrets() {
    let debug = format!("{:?}", credentials());
    assert!(!debug.contains(ACCESS_KEY));
    assert!(!debug.contains(SECRET_KEY));
    for endpoint in [
        "http://example.invalid",
        "https://example.invalid/?private-query",
        "https://user:private-password@example.invalid",
    ] {
        let error = Client::new(endpoint, "clips", credentials()).err().unwrap();
        assert!(!error.is_retryable());
        let report = format!("{error} {error:?}");
        assert!(!report.contains("private-query"));
        assert!(!report.contains("private-password"));
    }
}
