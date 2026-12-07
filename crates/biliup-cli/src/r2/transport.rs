use std::{env, fmt, time::Duration};

use bytes::Bytes;
use chrono::Utc;
use quick_xml::{Reader, escape, events::Event};
use reqwest::{
    Method, Response, StatusCode,
    header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST, HeaderMap, HeaderValue},
};
use ring::hmac;
use sha2::{Digest, Sha256};
use url::{Host, Position, Url};

const TASK_ID_HEADER: &str = "x-amz-meta-task-id";
const SOURCE_VERSION_HEADER: &str = "x-amz-meta-source-version";
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

pub(crate) struct Credentials {
    access_key: String,
    secret_key: String,
}

impl Credentials {
    pub(crate) fn new(access_key: String, secret_key: String) -> Self {
        Self {
            access_key,
            secret_key,
        }
    }

    pub(crate) fn from_env() -> Result<Self, TransferError> {
        let access_key = env::var("R2_ACCESS_KEY_ID")
            .map_err(|_| TransferError::Configuration("R2_ACCESS_KEY_ID is missing or invalid"))?;
        let secret_key = env::var("R2_SECRET_ACCESS_KEY").map_err(|_| {
            TransferError::Configuration("R2_SECRET_ACCESS_KEY is missing or invalid")
        })?;
        let credentials = Self::new(access_key, secret_key);
        credentials.validate()?;
        Ok(credentials)
    }

    fn validate(&self) -> Result<(), TransferError> {
        if self.access_key.is_empty()
            || !self
                .access_key
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            || self.secret_key.is_empty()
            || !self.secret_key.bytes().all(|c| c.is_ascii_graphic())
        {
            return Err(TransferError::Configuration("R2 credentials are invalid"));
        }
        Ok(())
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials([redacted])")
    }
}

pub(crate) struct ObjectIdentity {
    pub task_id: String,
    pub source_version: String,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TransferError {
    #[error("{0}")]
    Configuration(&'static str),
    #[error("R2 network request failed")]
    Network,
    #[error("R2 request returned HTTP {0}")]
    Http(StatusCode),
    #[error("R2 returned an invalid response: {0}")]
    InvalidResponse(&'static str),
    #[error("R2 rejected the multipart operation")]
    RemoteError,
    #[error("R2 reported a temporary multipart error")]
    TemporaryRemoteError,
}

impl TransferError {
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Network | Self::TemporaryRemoteError => true,
            Self::Http(status) => {
                matches!(
                    *status,
                    StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
                ) || status.is_server_error()
            }
            _ => false,
        }
    }

    fn request(error: reqwest::Error) -> Self {
        if error.is_builder() {
            Self::Configuration("could not build R2 request")
        } else if error.is_decode() {
            Self::InvalidResponse("invalid response encoding")
        } else {
            Self::Network
        }
    }

    fn xml(_: impl std::error::Error) -> Self {
        Self::InvalidResponse("invalid S3 XML")
    }
}

pub(crate) struct Client {
    http: reqwest::Client,
    endpoint: Url,
    bucket: String,
    credentials: Credentials,
}

impl Client {
    pub(crate) fn new(
        endpoint: &str,
        bucket: &str,
        credentials: Credentials,
    ) -> Result<Self, TransferError> {
        credentials.validate()?;
        let endpoint = Url::parse(endpoint)
            .map_err(|_| TransferError::Configuration("R2 endpoint is invalid"))?;
        let test_http = cfg!(test)
            && endpoint.scheme() == "http"
            && match endpoint.host() {
                Some(Host::Ipv4(addr)) => addr.is_loopback(),
                Some(Host::Ipv6(addr)) => addr.is_loopback(),
                Some(Host::Domain("localhost")) => true,
                _ => false,
            };
        if (endpoint.scheme() != "https" && !test_http)
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(TransferError::Configuration(
                "R2 endpoint must be an HTTPS origin",
            ));
        }
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(TransferError::Configuration("R2 bucket name is invalid"));
        }

        let builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(120));
        let builder = if test_http {
            builder.no_proxy()
        } else {
            builder
        };
        let http = builder
            .build()
            .map_err(|_| TransferError::Configuration("could not initialize R2 HTTP client"))?;
        Ok(Self {
            http,
            endpoint,
            bucket: bucket.to_owned(),
            credentials,
        })
    }

    pub(crate) async fn head(
        &self,
        key: &str,
        identity: &ObjectIdentity,
        bytes: u64,
    ) -> Result<bool, TransferError> {
        let response = self
            .send(Method::HEAD, key, &[], HeaderMap::new(), Bytes::new())
            .await?;
        match response.status() {
            StatusCode::OK => {
                let headers = response.headers();
                let length = headers
                    .get(CONTENT_LENGTH)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok());
                Ok(length == Some(bytes)
                    && exact_header(headers, TASK_ID_HEADER, &identity.task_id)
                    && exact_header(headers, SOURCE_VERSION_HEADER, &identity.source_version))
            }
            StatusCode::NOT_FOUND => Ok(false),
            status => Err(TransferError::Http(status)),
        }
    }

    pub(crate) async fn create_multipart(
        &self,
        key: &str,
        identity: &ObjectIdentity,
        content_type: &str,
    ) -> Result<String, TransferError> {
        let headers = object_headers(identity, content_type)?;
        let response = self
            .send(Method::POST, key, &[("uploads", "")], headers, Bytes::new())
            .await?;
        let body = read_body(require_success(response)?).await?;
        match parse_xml(&body)? {
            (XmlKind::Created, Some(id)) if !id.trim().is_empty() => Ok(id),
            (XmlKind::Error, code) => Err(remote_error(code.as_deref())),
            _ => Err(TransferError::InvalidResponse(
                "missing multipart upload ID",
            )),
        }
    }

    pub(crate) async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u32,
        bytes: Bytes,
    ) -> Result<String, TransferError> {
        let part_number = number.to_string();
        let response = self
            .send(
                Method::PUT,
                key,
                &[("partNumber", &part_number), ("uploadId", upload_id)],
                HeaderMap::new(),
                bytes,
            )
            .await?;
        let response = require_success(response)?;
        let etag = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or(TransferError::InvalidResponse("missing part ETag"))?;
        Ok(etag.to_owned())
    }

    pub(crate) async fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        etags: &[(u32, String)],
    ) -> Result<(), TransferError> {
        use fmt::Write;

        let mut xml = String::from("<CompleteMultipartUpload>");
        for (number, etag) in etags {
            let etag = escape::escape(etag);
            write!(
                xml,
                "<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>"
            )
            .expect("writing to a String is infallible");
        }
        xml.push_str("</CompleteMultipartUpload>");
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
        let response = self
            .send(
                Method::POST,
                key,
                &[("uploadId", upload_id)],
                headers,
                Bytes::from(xml),
            )
            .await?;
        let body = read_body(require_success(response)?).await?;
        match parse_xml(&body)? {
            (XmlKind::Completed, _) => Ok(()),
            (XmlKind::Error, code) => Err(remote_error(code.as_deref())),
            _ => Err(TransferError::InvalidResponse(
                "missing multipart completion result",
            )),
        }
    }

    pub(crate) async fn abort_multipart(
        &self,
        key: &str,
        upload_id: &str,
    ) -> Result<(), TransferError> {
        let response = self
            .send(
                Method::DELETE,
                key,
                &[("uploadId", upload_id)],
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        let status = response.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        if let Ok(body) = read_body(response).await
            && let Ok((XmlKind::Error, Some(code))) = parse_xml(&body)
            && code == "NoSuchUpload"
        {
            return Ok(());
        }
        Err(TransferError::Http(status))
    }

    pub(crate) async fn put_empty(
        &self,
        key: &str,
        identity: &ObjectIdentity,
        content_type: &str,
    ) -> Result<(), TransferError> {
        let headers = object_headers(identity, content_type)?;
        let response = self
            .send(Method::PUT, key, &[], headers, Bytes::new())
            .await?;
        require_success(response).map(|_| ())
    }

    async fn send(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        mut headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response, TransferError> {
        if key.is_empty() {
            return Err(TransferError::Configuration("R2 object key is empty"));
        }
        let path = format!("/{}/{}", self.bucket, encode(key, true));
        let mut encoded: Vec<_> = query
            .iter()
            .map(|(key, value)| (encode(key, false), encode(value, false)))
            .collect();
        encoded.sort_unstable();
        let query = encoded
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join("&");

        let mut url = self.endpoint.clone();
        url.set_path(&path);
        if url.path() != path {
            return Err(TransferError::Configuration(
                "R2 object key cannot be represented without path normalization",
            ));
        }
        if !query.is_empty() {
            url.set_query(Some(&query));
        }

        let now = Utc::now();
        let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date = now.format("%Y%m%d").to_string();
        let payload_hash = format!("{:x}", Sha256::digest(&body));
        let authority = &url[Position::BeforeHost..Position::AfterPort];
        headers.insert(HOST, header(authority)?);
        headers.insert("x-amz-content-sha256", header(&payload_hash)?);
        headers.insert("x-amz-date", header(&timestamp)?);

        let mut names: Vec<_> = headers.keys().collect();
        names.sort_unstable_by(|left, right| left.as_str().cmp(right.as_str()));
        let signed_headers = names
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let mut canonical_headers = String::new();
        for name in names {
            let value = headers[name]
                .to_str()
                .map_err(|_| TransferError::Configuration("R2 request header is invalid"))?;
            let value = value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
            canonical_headers.push_str(name.as_str());
            canonical_headers.push(':');
            canonical_headers.push_str(&value);
            canonical_headers.push('\n');
        }

        let canonical = format!(
            "{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{date}/auto/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{:x}",
            Sha256::digest(canonical)
        );
        let initial_key = format!("AWS4{}", self.credentials.secret_key);
        let date_key = sign(initial_key.as_bytes(), &date);
        let region_key = sign(date_key.as_ref(), "auto");
        let service_key = sign(region_key.as_ref(), "s3");
        let signing_key = sign(service_key.as_ref(), "aws4_request");
        let signature: String = sign(signing_key.as_ref(), &string_to_sign)
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mut authorization = header(&format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.credentials.access_key,
        ))?;
        authorization.set_sensitive(true);
        headers.insert(AUTHORIZATION, authorization);

        self.http
            .request(method, url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(TransferError::request)
    }
}

fn sign(key: &[u8], value: &str) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), value.as_bytes())
}

fn header(value: &str) -> Result<HeaderValue, TransferError> {
    HeaderValue::from_str(value)
        .map_err(|_| TransferError::Configuration("R2 request header is invalid"))
}

fn exact_header(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    let matching = headers.get_all(name);
    let mut values = matching.iter();
    values
        .next()
        .is_some_and(|value| value.as_bytes() == expected.as_bytes())
        && values.next().is_none()
}

fn object_headers(
    identity: &ObjectIdentity,
    content_type: &str,
) -> Result<HeaderMap, TransferError> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, header(content_type)?);
    headers.insert(TASK_ID_HEADER, header(&identity.task_id)?);
    headers.insert(SOURCE_VERSION_HEADER, header(&identity.source_version)?);
    Ok(headers)
}

fn encode(value: &str, preserve_slashes: bool) -> String {
    use fmt::Write;

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (byte == b'/' && preserve_slashes)
        {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").expect("writing to a String is infallible");
        }
    }
    encoded
}

fn require_success(response: Response) -> Result<Response, TransferError> {
    if response.status().is_success() {
        Ok(response)
    } else {
        Err(TransferError::Http(response.status()))
    }
}

async fn read_body(mut response: Response) -> Result<Vec<u8>, TransferError> {
    const TOO_LARGE: TransferError = TransferError::InvalidResponse("response exceeds 1 MiB");
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(TOO_LARGE);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(TransferError::request)? {
        if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
            return Err(TOO_LARGE);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Clone, Copy)]
enum XmlKind {
    Created,
    Completed,
    Error,
}

fn parse_xml(body: &[u8]) -> Result<(XmlKind, Option<String>), TransferError> {
    const INVALID: TransferError = TransferError::InvalidResponse("invalid S3 XML");
    let xml = std::str::from_utf8(body).map_err(TransferError::xml)?;
    let mut reader = Reader::from_str(xml);
    reader.config_mut().expand_empty_elements = true;
    let mut depth: usize = 0;
    let mut kind = None;
    let mut value = None;
    loop {
        match reader.read_event().map_err(TransferError::xml)? {
            Event::Start(tag) if depth == 0 => {
                if kind.is_some() {
                    return Err(INVALID);
                }
                kind = Some(match tag.local_name().as_ref() {
                    b"InitiateMultipartUploadResult" => XmlKind::Created,
                    b"CompleteMultipartUploadResult" => XmlKind::Completed,
                    b"Error" => XmlKind::Error,
                    _ => return Err(INVALID),
                });
                depth = 1;
            }
            Event::Start(tag) => {
                let local = tag.local_name();
                let capture = depth == 1
                    && matches!(
                        (kind, local.as_ref()),
                        (Some(XmlKind::Created), b"UploadId") | (Some(XmlKind::Error), b"Code")
                    );
                if capture {
                    let text = reader.read_text(tag.name()).map_err(TransferError::xml)?;
                    if value.is_some() || text.contains('<') {
                        return Err(INVALID);
                    }
                    value = Some(
                        escape::unescape(&text)
                            .map_err(TransferError::xml)?
                            .into_owned(),
                    );
                } else {
                    depth += 1;
                }
            }
            Event::End(_) => depth = depth.checked_sub(1).ok_or(INVALID)?,
            Event::Text(text) if depth <= 1 && !text.iter().all(u8::is_ascii_whitespace) => {
                return Err(INVALID);
            }
            Event::CData(_) if depth <= 1 => return Err(INVALID),
            Event::DocType(_) => return Err(INVALID),
            Event::Eof if depth == 0 => return kind.map(|kind| (kind, value)).ok_or(INVALID),
            Event::Eof => return Err(INVALID),
            _ => {}
        }
    }
}

fn remote_error(code: Option<&str>) -> TransferError {
    match code {
        Some("InternalError" | "ServiceUnavailable" | "SlowDown" | "RequestTimeout") => {
            TransferError::TemporaryRemoteError
        }
        _ => TransferError::RemoteError,
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod tests;
