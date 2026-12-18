//! Resolve audit client addresses only through explicitly trusted proxies.

use axum::{
    body::Body,
    extract::{ConnectInfo, State},
    http::Request,
    middleware::Next,
    response::Response,
};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct ClientIp(pub String);

pub(crate) async fn client_ip_middleware(
    State(proxies): State<Arc<TrustedProxies>>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let client_ip = proxies.client_ip(&req);
    req.extensions_mut().insert(ClientIp(client_ip));
    next.run(req).await
}

/// Trusted-proxy matcher for exact addresses and CIDR networks.
pub(crate) struct TrustedProxies {
    addresses: Vec<IpAddr>,
    networks: Vec<(IpAddr, u8)>,
}

impl TrustedProxies {
    pub(crate) fn parse(entries: &[String]) -> Self {
        let mut addresses = Vec::new();
        let mut networks = Vec::new();
        for entry in entries {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            if let Some((network, prefix)) = entry.split_once('/') {
                let parsed_network = network.parse::<IpAddr>();
                let parsed_prefix = prefix.parse::<u8>();
                match (parsed_network, parsed_prefix) {
                    (Ok(address), Ok(prefix_len)) if prefix_ok(&address, prefix_len) => {
                        networks.push((address, prefix_len));
                    }
                    _ => tracing::warn!(%entry, "Invalid CIDR in ATHENA_TRUSTED_PROXIES"),
                }
            } else if let Ok(address) = entry.parse::<IpAddr>() {
                addresses.push(address);
            } else {
                tracing::warn!(%entry, "Invalid address in ATHENA_TRUSTED_PROXIES");
            }
        }
        Self {
            addresses,
            networks,
        }
    }

    fn client_ip(&self, req: &Request<Body>) -> String {
        let direct_ip = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(addr)| addr.ip())
            .unwrap_or(IpAddr::from([127, 0, 0, 1]));
        if self.contains(direct_ip) {
            if let Some(forwarded) = req
                .headers()
                .get("x-forwarded-for")
                .and_then(|value| value.to_str().ok())
            {
                if let Some(first) = forwarded.split(',').next() {
                    if let Ok(forwarded_ip) = first.trim().parse::<IpAddr>() {
                        return forwarded_ip.to_string();
                    }
                }
            }
        }
        direct_ip.to_string()
    }

    fn contains(&self, ip: IpAddr) -> bool {
        if self.addresses.contains(&ip) {
            return true;
        }
        self.networks
            .iter()
            .any(|(network, prefix)| ip_in_network(ip, *network, *prefix))
    }
}

fn prefix_ok(address: &IpAddr, prefix: u8) -> bool {
    match address {
        IpAddr::V4(_) => prefix <= 32,
        IpAddr::V6(_) => prefix <= 128,
    }
}

fn ip_in_network(ip: IpAddr, network: IpAddr, prefix: u8) -> bool {
    match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(network)) => {
            let shift = 32 - u32::from(prefix);
            if shift >= 32 {
                return true;
            }
            (u32::from(ip) >> shift) == (u32::from(network) >> shift)
        }
        (IpAddr::V6(ip), IpAddr::V6(network)) => {
            let shift = 128 - u32::from(prefix);
            if shift >= 128 {
                return true;
            }
            (u128::from(ip) >> shift) == (u128::from(network) >> shift)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trusted_proxy_matching_supports_cidr() {
        let proxies = TrustedProxies::parse(&[
            "127.0.0.1".to_string(),
            "10.0.0.0/8".to_string(),
            "bogus".to_string(),
            "172.16.0.0/999".to_string(),
        ]);
        assert!(proxies.contains("127.0.0.1".parse().unwrap()));
        assert!(proxies.contains("10.1.2.3".parse().unwrap()));
        assert!(!proxies.contains("192.168.1.1".parse().unwrap()));
        assert!(!proxies.contains("172.16.0.1".parse().unwrap()));
    }

    #[test]
    fn trusted_proxy_uses_a_valid_first_forwarded_ip() {
        let proxies = TrustedProxies::parse(&["127.0.0.1".to_string(), "10.0.0.0/8".to_string()]);
        let mut request = Request::builder()
            .header("x-forwarded-for", "203.0.113.8, 35.191.0.1")
            .body(Body::empty())
            .expect("request");
        request.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            "10.1.2.3".parse().expect("peer IP"),
            8000,
        )));

        assert_eq!(proxies.client_ip(&request), "203.0.113.8");
    }

    #[test]
    fn malformed_or_untrusted_forwarded_ip_falls_back_to_the_peer() {
        let proxies = TrustedProxies::parse(&["127.0.0.1".to_string(), "10.0.0.0/8".to_string()]);
        let mut malformed = Request::builder()
            .header("x-forwarded-for", "not-an-ip, 203.0.113.8")
            .body(Body::empty())
            .expect("request");
        malformed
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                "10.1.2.3".parse().expect("peer IP"),
                8000,
            )));
        assert_eq!(proxies.client_ip(&malformed), "10.1.2.3");

        let mut untrusted = Request::builder()
            .header("x-forwarded-for", "203.0.113.8")
            .body(Body::empty())
            .expect("request");
        untrusted
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(
                "192.168.1.10".parse().expect("peer IP"),
                8000,
            )));
        assert_eq!(proxies.client_ip(&untrusted), "192.168.1.10");
    }
}
