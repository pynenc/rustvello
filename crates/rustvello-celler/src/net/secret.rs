//! The shared secret: each side proves that it knows it, and nobody sends it. Whoever
//! knows it can read and change everything. Somebody in the middle sees one proof, and can
//! try a list of short secrets on it: only a long random one is safe from that.

use sha2::{Digest, Sha256};

/// Bytes of one side's random number in a handshake.
pub(crate) const NONCE: usize = 32;
const BLOCK: usize = 64;

/// What every client and every keeper of a store knows. Never printed.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(Vec<u8>);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_empty() {
            "no secret"
        } else {
            "a secret"
        })
    }
}

impl Secret {
    /// An empty text is no secret. Space at the ends does not count: a file with
    /// a secret often ends with a new line.
    pub fn new(text: &str) -> Self {
        Self(text.trim().as_bytes().to_vec())
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn is_none(&self) -> bool {
        self.0.is_empty()
    }

    /// The proof of one side: over both random numbers, its part in the talk, who it
    /// says it is, and what only the two ends of this connection know.
    pub(crate) fn proof(&self, parts: &[&[u8]]) -> [u8; 32] {
        let mut message = Vec::new();
        for part in parts {
            message.extend_from_slice(&(part.len() as u64).to_le_bytes());
            message.extend_from_slice(part);
        }
        hmac(&self.0, &message)
    }
}

/// HMAC with SHA-256 (RFC 2104).
fn hmac(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0_u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&sha256(&[key]));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let inner = block.map(|byte| byte ^ 0x36);
    let outer = block.map(|byte| byte ^ 0x5c);
    sha256(&[&outer, &sha256(&[&inner, message])])
}

pub(crate) fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

/// Takes the same time wherever two proofs differ.
pub(crate) fn same(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let differs = a.iter().zip(b).fold(0, |all, (a, b)| all | (a ^ b));
    std::hint::black_box(differs) == 0
}

/// A random number for one handshake, from the system's source.
pub(crate) fn nonce() -> [u8; NONCE] {
    let mut nonce = [0; NONCE];
    nonce[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::hex;

    #[test]
    fn hmac_gives_the_values_of_rfc_4231() {
        for (key, message, expected) in [
            (
                vec![0x0b; 20],
                b"Hi There".to_vec(),
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
            ),
            (
                b"Jefe".to_vec(),
                b"what do ya want for nothing?".to_vec(),
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
            ),
            (
                vec![0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First".to_vec(),
                "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
            ),
        ] {
            assert_eq!(hex(&hmac(&key, &message)), expected);
        }
    }

    #[test]
    fn a_proof_is_only_right_for_its_own_talk_and_secret() {
        let secret = Secret::new("open sesame\n");
        let proof = secret.proof(&[b"client", &[1; 32], &[2; 32]]);
        assert!(same(
            &proof,
            &Secret::new("open sesame").proof(&[b"client", &[1; 32], &[2; 32]])
        ));
        for other in [
            secret.proof(&[b"keeper", &[1; 32], &[2; 32]]),
            secret.proof(&[b"client", &[2; 32], &[1; 32]]),
            secret.proof(&[b"client\x01", &[1; 31], &[2; 32]]),
            Secret::none().proof(&[b"client", &[1; 32], &[2; 32]]),
        ] {
            assert!(!same(&proof, &other));
        }
        assert_eq!(format!("{secret:?}"), "a secret");
    }
}
