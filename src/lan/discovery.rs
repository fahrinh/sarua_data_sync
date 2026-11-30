//! mDNS discovery helpers.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

use mdns_sd::{ResolvedService, ServiceInfo};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::lan::identity::Identity;
use crate::lan::protocol::{DISCOVERY_WINDOW_SECS, discovery_tag};

/// mDNS service type used by LAN sync.
pub const SERVICE_TYPE: &str = "_sarua-sync._tcp.local.";

/// Builds an advertisement for a peer endpoint.
pub(crate) fn service_info(
    identity: &Identity,
    discovery_key: &[u8; 32],
    scope_id: &str,
    address: SocketAddr,
) -> Result<ServiceInfo> {
    let advertise_ip = if address.ip().is_unspecified() {
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
    } else {
        address.ip()
    };
    let window = crate::fsutil::now_ms() / 1000 / DISCOVERY_WINDOW_SECS;
    let mut properties = HashMap::new();
    properties.insert("v".to_owned(), "1".to_owned());
    properties.insert("proto".to_owned(), "1".to_owned());
    properties.insert("did".to_owned(), identity.device_id().to_owned());
    properties.insert("scope".to_owned(), scope_hash(scope_id));
    properties.insert(
        "tag".to_owned(),
        discovery_tag(discovery_key, scope_id, window),
    );
    let short = identity.device_id().get(..8).unwrap_or("peer");
    let instance = format!("sarua-{short}");
    let host = format!("sarua-{short}.local.");
    ServiceInfo::new(
        SERVICE_TYPE,
        &instance,
        &host,
        advertise_ip.to_string().as_str(),
        address.port(),
        properties,
    )
    .map_err(|error| Error::Protocol(format!("cannot build mDNS advertisement: {error}")))
}

/// Extracts a private peer address from a resolved mDNS service.
pub(crate) fn peer_from_resolved(
    resolved: &ResolvedService,
    discovery_key: &[u8; 32],
    scope_id: &str,
    self_device_id: &str,
) -> Option<SocketAddr> {
    let properties = &resolved.txt_properties;
    if properties.get_property_val_str("v") != Some("1")
        || properties.get_property_val_str("proto") != Some("1")
    {
        return None;
    }
    let device_id = properties.get_property_val_str("did")?;
    if device_id == self_device_id || !crate::lan::protocol::valid_hex_32(device_id) {
        return None;
    }
    if properties.get_property_val_str("scope") != Some(scope_hash(scope_id).as_str()) {
        return None;
    }
    let tag = properties.get_property_val_str("tag")?;
    if !crate::lan::protocol::discovery_tag_valid(discovery_key, scope_id, tag) {
        return None;
    }
    resolved
        .addresses
        .iter()
        .map(mdns_sd::ScopedIp::to_ip_addr)
        .find(|address| crate::lan::protocol::is_private_address(*address))
        .map(|address| SocketAddr::new(address, resolved.port))
}

/// Returns the stable discovery scope hash.
#[must_use]
pub fn scope_hash(scope_id: &str) -> String {
    hex::encode(Sha256::digest(scope_id.as_bytes()))
}
