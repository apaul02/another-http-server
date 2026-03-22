use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    signal,
    sync::Semaphore,
};
use tracing::{error, info, warn};

const MAX_CONNECTIONS: usize = 1000;
const MAX_HEADER_BYTES: usize = 8 * 1024; // 8 KB

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let listener = TcpListener::bind("127.0.0.1:7878")
        .await
        .context("Failed to bind listener")?;

    info!("Listening on 127.0.0.1:7878");

    let semaphore = Arc::new(Semaphore::new(MAX_CONNECTIONS));

    loop {
        let accept = tokio::select! {
            result = listener.accept() => result,
            _ = signal::ctrl_c() => {
                info!("Shutdown signal recieved, stopping accept loop");
                break;
            }
        };

        let (stream, peer_addr) = match accept {
            Ok(conn) => conn,
            Err(e) => {
                error!("Accept Error: {e}");
                continue;
            }
        };
        let permit = match semaphore.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                warn!("Connection limit reached, dropping {peer_addr}");
                continue;
            }
        };

        tokio::spawn(async move {
            let _permit = permit;

            if let Err(e) = hanle_connection(stream, peer_addr).await {
                error!("Connection {peer_addr} error: {e:#}");
            }
        });
    }
    Ok(())
}
fn parse_route(request_line: &str) -> Option<String> {
    let mut parts = request_line.split_whitespace();
    let _method = parts.next()?;
    let path = parts.next()?;
    Some(path.to_string())
}

async fn hanle_connection(
    stream: tokio::net::TcpStream,
    peer_addr: std::net::SocketAddr,
) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let buf_reader = BufReader::new(reader);

    let mut request_line = String::new();

    let n = buf_reader
        .take(MAX_HEADER_BYTES as u64)
        .read_line(&mut request_line)
        .await
        .context("Failed to read request line")?;

    if n == 0 {
        return Ok(());
    }

    let request_line = request_line.trim();

    info!("{peer_addr} -> {request_line}");

    let route = parse_route(request_line);

    let (status, body) = match route.as_deref() {
        Some("/") => {
            let body = fs::read_to_string("index.html")
                .await
                .context("Failed to read index.html")?;
            ("HTTP/1.1 200 OK", body)
        }

        Some(path) => {
            warn!("404 for path: {path}");
            let body = fs::read("404.html")
                .await
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_else(|_| "<h1>404 Not Found</h1>".to_string());
            ("HTTP/1.1 404 NOT FOUND", body)
        }

        None => {
            warn!("Malformed request from {peer_addr}");
            (
                "HTTP/1.1 404 BAD REQUEST",
                "<h1>400 Bad Request</h1>".to_string(),
            )
        }
    };
    let response = format!(
        "{status}\r\nContent-Length: {}\r\nContent-Type: text/html; charset=utf-8\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );

    writer
        .write_all(response.as_bytes())
        .await
        .context("Faied to write response")?;

    writer.flush().await.context("Failed to flush writer")?;

    Ok(())
}
