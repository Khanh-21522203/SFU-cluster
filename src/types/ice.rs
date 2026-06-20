//! ICE signaling helpers shared by control-plane and gateway code.

/// ICE restart credentials extracted from an SDP answer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IceCredentials {
    pub ufrag: String,
    pub pwd:   String,
}

impl IceCredentials {
    pub fn is_complete(&self) -> bool {
        !self.ufrag.is_empty() && !self.pwd.is_empty()
    }
}

/// Extract `a=ice-ufrag:` and `a=ice-pwd:` attributes from an SDP blob.
///
/// This intentionally does not try to parse SDP generally. It is a narrow
/// scaffold for carrying target-node ICE restart credentials from `InitIce`
/// responses into gateway/client messages.
pub fn extract_ice_credentials(sdp: &str) -> IceCredentials {
    let mut creds = IceCredentials::default();

    for line in sdp.lines().map(str::trim) {
        if let Some(value) = line.strip_prefix("a=ice-ufrag:") {
            creds.ufrag = value.trim().to_string();
        } else if let Some(value) = line.strip_prefix("a=ice-pwd:") {
            creds.pwd = value.trim().to_string();
        }

        if creds.is_complete() {
            break;
        }
    }

    creds
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_ice_credentials_from_sdp() {
        let sdp = "v=0\r\na=ice-ufrag:abc123\r\na=ice-pwd:def456\r\n";

        let creds = extract_ice_credentials(sdp);

        assert_eq!(creds.ufrag, "abc123");
        assert_eq!(creds.pwd, "def456");
    }
}
