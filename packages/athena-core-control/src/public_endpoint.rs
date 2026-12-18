//! Public host and address policy for control-plane outbound connections.

use std::net::IpAddr;

use url::Host;

pub fn is_public_host(host: Host<&str>) -> bool {
    match host {
        Host::Domain(name) => {
            let name = name.trim_end_matches('.');
            !matches!(
                name,
                "localhost"
                    | "metadata"
                    | "metadata.google.internal"
                    | "instance-data.ec2.internal"
            ) && !name.ends_with(".localhost")
        }
        Host::Ipv4(address) => is_public_address(address.into()),
        Host::Ipv6(address) => is_public_address(address.into()),
    }
}

pub fn is_public_address(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(address) => {
            !(address.is_private()
                || address.is_loopback()
                || address.is_link_local()
                || address.is_documentation()
                || matches!(
                    address.octets(),
                    [0 | 224..=255, ..]
                        | [100, 64..=127, ..]
                        | [192, 0, 0, _]
                        | [192, 88, 99, _]
                        | [198, 18..=19, ..]
                ))
        }
        IpAddr::V6(address) => {
            let [prefix, next, ..] = address.segments();
            (0x2000..0x4000).contains(&prefix)
                && !matches!(
                    (prefix, next),
                    (0x2001, 0..=0x1ff | 0xdb8) | (0x2002, _) | (0x3fff, 0..=0xfff)
                )
        }
    }
}
