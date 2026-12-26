use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub reason: String,
    pub body: String,
}

pub async fn send_loopback_http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(String, String)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> Result<HttpResponse> {
    tokio::time::timeout(timeout, async move {
        let addr = format!("127.0.0.1:{}", port);
        let mut stream = TcpStream::connect(&addr)
            .await
            .with_context(|| format!("failed to connect to {}", addr))?;

        let norm_path = if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/{}", path)
        };
        let payload = body.unwrap_or(&[]);

        let mut req = format!(
            "{} {} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\nUser-Agent: wk3s/{}\r\n",
            method.trim().to_uppercase(),
            norm_path,
            port,
            env!("CARGO_PKG_VERSION")
        );
        let mut has_content_length = false;
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("host") || k.eq_ignore_ascii_case("connection") {
                continue;
            }
            if k.eq_ignore_ascii_case("content-length") {
                has_content_length = true;
            }
            req.push_str(&format!("{}: {}\r\n", k.trim(), v.trim()));
        }
        if !has_content_length
            && (!payload.is_empty()
                || method.eq_ignore_ascii_case("POST")
                || method.eq_ignore_ascii_case("PUT"))
        {
            req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        }
        req.push_str("\r\n");

        stream.write_all(req.as_bytes()).await?;
        if !payload.is_empty() {
            stream.write_all(payload).await?;
        }
        stream.flush().await?;

        let mut raw = Vec::with_capacity(4096);
        stream.read_to_end(&mut raw).await?;
        parse_http_response(&raw)
    })
    .await
    .context("loopback HTTP request timed out")?
}

fn parse_http_response(raw: &[u8]) -> Result<HttpResponse> {
    let Some(split_idx) = find_double_crlf(raw) else {
        bail!("malformed HTTP response (missing header terminator)");
    };
    let head = String::from_utf8_lossy(&raw[..split_idx]);
    let body_bytes = &raw[split_idx + 4..];

    let mut lines = head.split("\r\n");
    let status_line = lines.next().context("missing HTTP status line")?;
    let mut parts = status_line.splitn(3, ' ');
    let _http_ver = parts.next().context("missing HTTP version")?;
    let code_str = parts.next().context("missing HTTP status code")?;
    let status: u16 = code_str
        .parse()
        .with_context(|| format!("invalid HTTP status code '{}'", code_str))?;
    let reason = parts.next().unwrap_or("").trim().to_string();

    let mut is_chunked = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
        }
    }

    let decoded = if is_chunked {
        decode_chunked(body_bytes).unwrap_or_else(|| body_bytes.to_vec())
    } else {
        body_bytes.to_vec()
    };

    Ok(HttpResponse {
        status,
        reason,
        body: String::from_utf8_lossy(&decoded).into_owned(),
    })
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn decode_chunked(mut buf: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = buf.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&buf[..line_end]).ok()?;
        let size_hex = size_str.split(';').next()?.trim();
        let chunk_len = usize::from_str_radix(size_hex, 16).ok()?;
        buf = &buf[line_end + 2..];
        if chunk_len == 0 {
            break;
        }
        if buf.len() < chunk_len + 2 {
            return None;
        }
        out.extend_from_slice(&buf[..chunk_len]);
        buf = &buf[chunk_len + 2..];
    }
    Some(out)
}
