//! What the door knows about SSH keys, and nothing else does: how a host key
//! comes from its seed, when an offered key is one of the authorized set, and
//! how a key is named.

use russh::keys::HashAlg;
use russh::keys::PrivateKey;
use russh::keys::PublicKey;
use russh::keys::ssh_key::private::Ed25519Keypair;
use russh::keys::ssh_key::private::KeypairData;

use crate::FrontDoorError;

/// The host key of a machine's host-key seed: the Ed25519 key with the seed
/// as its private key (machine §2).
pub(crate) fn host_key(seed: &[u8]) -> Result<PrivateKey, FrontDoorError> {
    let seed: &[u8; 32] = seed
        .try_into()
        .map_err(|_| FrontDoorError(format!("host-key seed: {} bytes, not 32", seed.len())))?;
    PrivateKey::new(KeypairData::Ed25519(Ed25519Keypair::from_seed(seed)), "")
        .map_err(|e| FrontDoorError(format!("host key: {e}")))
}

/// Whether `offered` is one of the `authorized` lines. Key data decides, not
/// the whole line: a journaled line carries a comment the key on the wire
/// does not.
pub(crate) fn is_authorized(offered: &PublicKey, authorized: &[String]) -> bool {
    let same = |line: &String| {
        PublicKey::from_openssh(line).is_ok_and(|known| known.key_data() == offered.key_data())
    };
    authorized.iter().any(same)
}

fn fingerprint_of(key: &PublicKey) -> String {
    key.fingerprint(HashAlg::Sha256).to_string()
}

/// The name of the key on an OpenSSH public key line: its SHA-256
/// fingerprint as OpenSSH prints it, `SHA256:` then base64 without padding. A
/// machine's authorized key set is keyed by it, and an attachment's principal
/// begins with it. An error is a line that is not a public key.
pub fn fingerprint(openssh_line: &str) -> Result<String, FrontDoorError> {
    let parsed = PublicKey::from_openssh(openssh_line.trim());
    let key = parsed.map_err(|e| FrontDoorError(format!("not an OpenSSH public key: {e}")))?;
    Ok(fingerprint_of(&key))
}

/// The principal journaled for a connection (M4): the authenticating key's
/// fingerprint, then the user name in parentheses. The name never stands
/// alone, because the client chooses it freely.
pub(crate) fn principal(user: &str, key: &PublicKey) -> String {
    let fingerprint = fingerprint_of(key);
    if user.is_empty() {
        fingerprint
    } else {
        format!("{fingerprint} ({user})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As `ssh-keygen` writes a public key file, comment and newline included.
    const LINE: &str = "ssh-ed25519 \
        AAAAC3NzaC1lZDI1NTE5AAAAIEkzZYdEwvDR8o8ZY/aaZUFEPcNMBwYrqMK1YvTJerNo \
        machine-frontdoor-test\n";
    const OTHER: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJN9X7fpWdp5R6dj0ZjKrNu7Gikc25+5DDH+WJzTl+pk";

    fn key(line: &str) -> PublicKey {
        PublicKey::from_openssh(line.trim()).expect("a public key")
    }

    #[test]
    fn a_key_is_authorized_by_its_data_whatever_its_comment() {
        let bare = LINE.trim().rsplit_once(' ').expect("a comment").0;
        for authorized in [LINE.trim(), bare] {
            assert!(is_authorized(&key(LINE), &[authorized.to_string()]));
        }
        assert!(!is_authorized(&key(OTHER), &[LINE.trim().to_string()]));
        assert!(!is_authorized(&key(LINE), &[]));
        // A line that does not parse authorizes nobody, and hides no other.
        let lines = ["not a key".to_string(), OTHER.to_string()];
        assert!(!is_authorized(&key(LINE), &lines));
        assert!(is_authorized(&key(OTHER), &lines));
    }

    #[test]
    fn a_key_is_named_by_its_sha256_fingerprint() {
        // What `ssh-keygen -lf` prints for the same line.
        let fingerprint = fingerprint(LINE).expect("a key line");
        assert_eq!(
            fingerprint,
            "SHA256:cZ2YSqU86aksCdRsPbel/DShq6gg6ZPd1PLeYTyfezk"
        );
        assert_eq!(principal("", &key(LINE)), fingerprint);
        assert_eq!(
            principal("alice", &key(LINE)),
            format!("{fingerprint} (alice)")
        );
        assert!(super::fingerprint("ssh-ed25519 not-base64").is_err());
    }

    #[test]
    fn the_host_key_is_the_seeds_and_a_seed_is_32_bytes() {
        let key = host_key(&[7; 32]).expect("a host key");
        let again = host_key(&[7; 32]).expect("a host key");
        assert_eq!(key.public_key().key_data(), again.public_key().key_data());
        let other = host_key(&[8; 32]).expect("a host key");
        assert_ne!(key.public_key().key_data(), other.public_key().key_data());
        assert!(host_key(&[7; 31]).is_err());
    }
}
