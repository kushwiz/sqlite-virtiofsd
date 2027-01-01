//! Minimal zero-dependency HTTP server exposing `/metrics` (Prometheus) and `/healthz`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use sqlitefs_fuse::FuseServer;

const MAX_REQ_BYTES: usize = 4096;

pub fn spawn_metrics_server(addr: SocketAddr, server: Arc<FuseServer>) -> Result<SocketAddr> {
    let listener = TcpListener::bind(addr)
        .with_context(|| format!("bind metrics HTTP listener on {addr}"))?;
    let local_addr = listener.local_addr().context("read metrics local addr")?;

    std::thread::Builder::new()
        .name("metrics-http".to_string())
        .spawn(move || {
            for stream in listener.incoming() {
                match stream {
                    Ok(mut conn) => {
                        if let Err(e) = handle_connection(&mut conn, &server) {
                            tracing::debug!(error = %e, "metrics HTTP request failed");
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "metrics HTTP accept error");
                    }
                }
            }
        })
        .context("spawn metrics HTTP thread")?;

    Ok(local_addr)
}

fn handle_connection(stream: &mut TcpStream, server: &FuseServer) -> std::io::Result<()> {
    let timeout = Some(Duration::from_secs(2));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;

    let mut buf = [0u8; MAX_REQ_BYTES];
    let n = stream.read(&mut buf)?;
    if n == 0 {
        return Ok(());
    }

    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");

    let (status, content_type, body) = match (method, path) {
        ("GET", "/healthz") | ("HEAD", "/healthz") => {
            ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string())
        }
        ("GET", "/metrics") | ("HEAD", "/metrics") => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            server.render_prometheus_metrics(),
        ),
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".to_string(),
        ),
    };

    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    if method != "HEAD" {
        stream.write_all(body.as_bytes())?;
    }
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlitefs_core::{FsConfig, SqliteFs};
    use sqlitefs_fuse::CachePolicy;

    fn http_get(addr: SocketAddr, path: &str) -> String {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        s.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).unwrap();
        resp
    }

    #[test]
    fn metrics_and_healthz_endpoints_respond() {
        let fs = Arc::new(SqliteFs::open_in_memory(FsConfig::default()).unwrap());
        let server = Arc::new(FuseServer::new(fs, CachePolicy::Auto));
        let addr = spawn_metrics_server("127.0.0.1:0".parse().unwrap(), server).unwrap();

        let health = http_get(addr, "/healthz");
        assert!(health.starts_with("HTTP/1.1 200 OK"));
        assert!(health.ends_with("ok\n"));

        let metrics = http_get(addr, "/metrics");
        assert!(metrics.starts_with("HTTP/1.1 200 OK"));
        assert!(metrics.contains("sqlitefs_ops_total"));
        assert!(metrics.contains("sqlitefs_fuse_requests_total"));
        assert!(metrics.contains("sqlitefs_dirty_bytes"));

        let missing = http_get(addr, "/nope");
        assert!(missing.starts_with("HTTP/1.1 404 Not Found"));
    }
}
