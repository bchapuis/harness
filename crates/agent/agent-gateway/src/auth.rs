//! Identity at the gateway: the principal a bearer token proves (agent-gateway §5), and
//! the agent key a principal's agent id names (agent-gateway §5).

use std::collections::HashMap;
use std::net::IpAddr;
use std::net::SocketAddr;

/// The tenant identity a request acts as: ASCII letters, digits, `_`, `-`, and
/// `.`, never empty (agent-gateway §5). It holds no `/`, so a scoped key splits at
/// its first `/` into exactly the principal and the client's agent id.
#[derive(Clone, Debug, PartialEq)]
pub struct PrincipalId(String);

impl PrincipalId {
    pub fn parse(s: &str) -> Option<PrincipalId> {
        let ok = !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
        ok.then(|| PrincipalId(s.to_string()))
    }

    /// The scoped key for a client agent id, or `None` for a malformed id:
    /// an empty one, or one holding `/`. The gateway always supplies the prefix,
    /// so a client names only keys under its own principal. A delegated
    /// child's id opens with a decimal length and a `:` (agent §7), which no
    /// principal holds, so no client can name a child (agent-gateway §5).
    pub(crate) fn scope(&self, agent: &str) -> Option<String> {
        let ok = !agent.is_empty() && !agent.contains('/');
        ok.then(|| format!("{}/{agent}", self.0))
    }
}

/// The token verifier plug point: the principal a bearer token authenticates,
/// or `None` for an unknown or malformed token. Its contract is agent-gateway §3.2.
pub trait TokenVerifier: Send + Sync {
    fn verify(&self, token: &str) -> Option<PrincipalId>;
}

/// An operator's tokens file: each opaque secret names its principal.
pub struct StaticTokens(HashMap<String, PrincipalId>);

impl StaticTokens {
    /// Parse a tokens file: `<principal> <token>` per line. Blank lines are
    /// ignored, and so is a comment, from a `#` that opens a field to the end
    /// of its line; one inside a token is the token's own. A token listed
    /// twice is an error, since it would name two principals. An error names
    /// the line and quotes none of it: a token can stand in any field of a
    /// malformed one (agent-gateway §8).
    pub fn parse(text: &str) -> Result<StaticTokens, String> {
        let mut tokens = HashMap::new();
        for (n, line) in text.lines().enumerate() {
            let n = n + 1;
            let mut fields = line
                .split_whitespace()
                .take_while(|field| !field.starts_with('#'));
            let Some(principal) = fields.next() else {
                continue;
            };
            let token = fields
                .next()
                .ok_or_else(|| format!("line {n}: expected `<principal> <token>`"))?;
            if fields.next().is_some() {
                return Err(format!("line {n}: trailing text after the token"));
            }
            let principal = PrincipalId::parse(principal)
                .ok_or_else(|| format!("line {n}: invalid principal"))?;
            if tokens.insert(token.to_string(), principal).is_some() {
                return Err(format!("line {n}: token reused across principals"));
            }
        }
        Ok(StaticTokens(tokens))
    }
}

impl TokenVerifier for StaticTokens {
    fn verify(&self, token: &str) -> Option<PrincipalId> {
        self.0.get(token).cloned()
    }
}

/// The development verifier: the token is the principal, with no secret at
/// all. The binary serves it on a loopback bind only (agent-gateway §8).
pub struct InsecureTokens;

impl TokenVerifier for InsecureTokens {
    fn verify(&self, token: &str) -> Option<PrincipalId> {
        PrincipalId::parse(token)
    }
}

/// Whether a `<host>:<port>` listen address binds a loopback interface. A
/// socket address is tried first, so an IPv6 literal keeps its brackets and
/// its port together.
pub fn bind_is_loopback(bind: &str) -> bool {
    if let Ok(addr) = bind.parse::<SocketAddr>() {
        return addr.ip().is_loopback();
    }
    let host = bind.rsplit_once(':').map_or(bind, |(host, _)| host);
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn principal(s: &str) -> PrincipalId {
        PrincipalId::parse(s).unwrap()
    }

    #[test]
    fn a_principal_id_excludes_the_key_separator() {
        assert!(PrincipalId::parse("acme.corp_1-2").is_some());
        for bad in ["", "a/b", "a b", "10:alice"] {
            assert!(PrincipalId::parse(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn a_scoped_key_is_the_principal_then_the_agent() {
        let alice = principal("alice");
        assert_eq!(
            alice.scope("demo-1.2_3").as_deref(),
            Some("alice/demo-1.2_3")
        );
        for bad in ["", "demo/t-1"] {
            assert_eq!(alice.scope(bad), None, "{bad:?}");
        }
        // Another principal, or a near-miss name, names another key.
        assert_eq!(principal("bob").scope("demo").as_deref(), Some("bob/demo"));
        assert_eq!(
            principal("alicia").scope("demo").as_deref(),
            Some("alicia/demo")
        );
    }

    /// Agent-gateway §5, on the shape agent §7 derives under the parent key
    /// `alice/demo`.
    #[test]
    fn a_child_key_is_addressable_by_no_principal() {
        let child = "10:alice/demo/3:t-1/5:tu_42";
        // No principal owns it: its first segment is no principal id, though
        // `alice` appears inside it.
        assert!(PrincipalId::parse(child.split('/').next().unwrap()).is_none());
        // And no client can send it.
        assert_eq!(principal("alice").scope(child), None);
    }

    #[test]
    fn static_tokens_authenticate_only_listed_secrets() {
        let tokens = StaticTokens::parse(
            "# tokens\n\nalice  s3cret-alice\nbob\ts3cret-bob  # bob's key\ncarol abc#def\n",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(tokens.verify("abc#def"), Some(principal("carol")));
        assert_eq!(tokens.verify("s3cret-alice"), Some(principal("alice")));
        assert_eq!(tokens.verify("s3cret-bob"), Some(principal("bob")));
        for unknown in ["guess", "alice", "abc", ""] {
            assert_eq!(tokens.verify(unknown), None, "{unknown:?}");
        }
    }

    #[test]
    fn a_malformed_tokens_file_is_refused_by_line() {
        for (text, error) in [
            ("alice shared\nbob shared\n", "line 2: token reused"),
            ("a/b token", "line 1: invalid principal"),
            ("alice", "line 1: expected"),
            ("alice token extra", "line 1: trailing text"),
        ] {
            let Err(e) = StaticTokens::parse(text) else {
                panic!("{text:?} parsed");
            };
            assert!(e.starts_with(error), "{e}");
        }
    }

    /// Agent-gateway §8: the errors go to the log.
    #[test]
    fn a_malformed_tokens_file_leaks_no_token() {
        for text in [
            "s3cret+/= alice",
            "alice s3cret trailing",
            "a s3cret\nb s3cret",
        ] {
            let e = StaticTokens::parse(text).err().expect("refused");
            assert!(!e.contains("s3cret"), "{e}");
        }
    }

    #[test]
    fn insecure_tokens_take_a_well_formed_token_as_the_principal() {
        assert_eq!(InsecureTokens.verify("alice"), Some(principal("alice")));
        assert_eq!(InsecureTokens.verify("a/b"), None);
    }

    #[test]
    fn only_a_loopback_bind_is_loopback() {
        for bind in [
            "127.0.0.1:8080",
            "localhost:8080",
            "[::1]:8080",
            "127.0.0.1",
        ] {
            assert!(bind_is_loopback(bind), "{bind}");
        }
        for bind in [
            "0.0.0.0:8080",
            "10.0.0.5:8080",
            "[::]:8080",
            "example.com:80",
        ] {
            assert!(!bind_is_loopback(bind), "{bind}");
        }
    }
}
