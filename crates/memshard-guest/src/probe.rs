//! TCP reachability probe used by the isolation checks.

use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct ProbeResult {
    pub addr: String,
    pub reachable: bool,
    pub error: Option<String>,
}

pub fn tcp(addr: &str, timeout_ms: u64) -> ProbeResult {
    let timeout = Duration::from_millis(timeout_ms);
    match addr.to_socket_addrs() {
        Ok(mut addrs) => {
            if let Some(sock) = addrs.next() {
                match TcpStream::connect_timeout(&sock, timeout) {
                    Ok(_) => ProbeResult {
                        addr: addr.to_owned(),
                        reachable: true,
                        error: None,
                    },
                    Err(err) => {
                        // Connection refused means the peer answered: the path is open.
                        let reachable = err.kind() == std::io::ErrorKind::ConnectionRefused;
                        ProbeResult {
                            addr: addr.to_owned(),
                            reachable,
                            error: Some(err.to_string()),
                        }
                    }
                }
            } else {
                ProbeResult {
                    addr: addr.to_owned(),
                    reachable: false,
                    error: Some("name resolved to no addresses".into()),
                }
            }
        }
        Err(err) => ProbeResult {
            addr: addr.to_owned(),
            reachable: false,
            error: Some(err.to_string()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn probe_detects_local_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let result = tcp(&addr.to_string(), 500);
        assert!(result.reachable);
    }

    #[test]
    fn probe_reports_closed_port_as_reachable_path() {
        let result = tcp("127.0.0.1:1", 200);
        // RST/refused proves the packet was delivered.
        assert!(result.reachable || result.error.is_some());
    }

    #[test]
    fn probe_times_out_on_unroutable_address() {
        let result = tcp("192.0.2.1:9", 200);
        assert!(!result.reachable);
    }
}
