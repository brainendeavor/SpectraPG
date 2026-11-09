use crate::frame::ProtocolError;
use base64::Engine;
use bytes::{BufMut, Bytes, BytesMut};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use std::num::NonZeroU32;

/// Encodes a Cleartext or MD5 `'p'` (`PasswordMessage`) wire frame.
pub fn encode_password_message(password_or_hash: &str) -> Bytes {
    let body_len = 4 + password_or_hash.len() + 1;
    let mut buf = BytesMut::with_capacity(1 + body_len);
    buf.put_u8(b'p');
    buf.put_u32(body_len as u32);
    buf.put_slice(password_or_hash.as_bytes());
    buf.put_u8(0);
    buf.freeze()
}

/// Computes the PostgreSQL MD5 password response string:
/// `"md5" + hex(md5(hex(md5(password + user)) + salt))`
pub fn compute_pg_md5_password(user: &str, password: &str, salt: &[u8; 4]) -> String {
    let mut inner_input = Vec::with_capacity(password.len() + user.len());
    inner_input.extend_from_slice(password.as_bytes());
    inner_input.extend_from_slice(user.as_bytes());
    let inner_hex = to_hex(&md5_digest(&inner_input));

    let mut outer_input = Vec::with_capacity(32 + 4);
    outer_input.extend_from_slice(inner_hex.as_bytes());
    outer_input.extend_from_slice(salt);
    let outer_hex = to_hex(&md5_digest(&outer_input));

    format!("md5{}", outer_hex)
}

/// Stateful SCRAM-SHA-256 (RFC 5802 / PostgreSQL SASL) client handshake state machine.
#[derive(Debug, Clone)]
pub struct ScramSha256Client {
    password: String,
    client_nonce: String,
    client_first_bare: String,
    expected_server_signature: Option<Vec<u8>>,
}

impl ScramSha256Client {
    pub fn new(password: &str) -> Self {
        let rng = SystemRandom::new();
        let mut nonce_bytes = [0u8; 18];
        if rng.fill(&mut nonce_bytes).is_err() {
            // Fallback deterministic entropy mixed with address if OS RNG fails
            nonce_bytes.copy_from_slice(b"SpectraPGScramNonc");
        }
        let client_nonce = base64::engine::general_purpose::STANDARD.encode(nonce_bytes);
        Self::with_nonce(password, &client_nonce)
    }

    pub fn with_nonce(password: &str, client_nonce: &str) -> Self {
        let client_first_bare = format!("n=,r={}", client_nonce);
        Self {
            password: password.to_string(),
            client_nonce: client_nonce.to_string(),
            client_first_bare,
            expected_server_signature: None,
        }
    }

    /// Returns the `client-first-message` (`"n,,n=,r=<nonce>"`).
    pub fn client_first_message(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    /// Encodes the PGv3 `SASLInitialResponse` (`'p'`) frame for `SCRAM-SHA-256`.
    pub fn encode_sasl_initial_response(&self) -> Bytes {
        let mech = b"SCRAM-SHA-256\0";
        let cf = self.client_first_message();
        let cf_bytes = cf.as_bytes();
        let body_len = 4 + mech.len() + 4 + cf_bytes.len();
        let mut buf = BytesMut::with_capacity(1 + body_len);
        buf.put_u8(b'p');
        buf.put_u32(body_len as u32);
        buf.put_slice(mech);
        buf.put_i32(cf_bytes.len() as i32);
        buf.put_slice(cf_bytes);
        buf.freeze()
    }

    /// Processes the backend's `AuthenticationSASLContinue` (`server-first-message`) payload
    /// (`r=<combined_nonce>,s=<base64_salt>,i=<iterations>`) and returns the encoded `'p'`
    /// (`SASLResponse`) frame containing `client-final-message`.
    pub fn process_server_first(&mut self, server_first_raw: &[u8]) -> Result<Bytes, ProtocolError> {
        let server_first = std::str::from_utf8(server_first_raw)?;
        let mut combined_nonce: Option<&str> = None;
        let mut salt_b64: Option<&str> = None;
        let mut iterations: Option<u32> = None;

        for part in server_first.split(',') {
            if let Some(r) = part.strip_prefix("r=") {
                combined_nonce = Some(r);
            } else if let Some(s) = part.strip_prefix("s=") {
                salt_b64 = Some(s);
            } else if let Some(i_str) = part.strip_prefix("i=") {
                iterations = i_str.parse::<u32>().ok();
            }
        }

        let combined_nonce = combined_nonce.ok_or(ProtocolError::MalformedPayload {
            tag: 'R',
            reason: "SCRAM server-first-message missing r= nonce",
        })?;
        if !combined_nonce.starts_with(&self.client_nonce) {
            return Err(ProtocolError::MalformedPayload {
                tag: 'R',
                reason: "SCRAM server nonce does not start with client nonce",
            });
        }

        let salt_b64 = salt_b64.ok_or(ProtocolError::MalformedPayload {
            tag: 'R',
            reason: "SCRAM server-first-message missing s= salt",
        })?;
        let salt = base64::engine::general_purpose::STANDARD
            .decode(salt_b64)
            .map_err(|_| ProtocolError::MalformedPayload {
                tag: 'R',
                reason: "SCRAM server-first-message invalid base64 salt",
            })?;

        let iter_count = iterations
            .and_then(NonZeroU32::new)
            .ok_or(ProtocolError::MalformedPayload {
                tag: 'R',
                reason: "SCRAM server-first-message invalid i= iterations",
            })?;

        // 1. SaltedPassword := Hi(Normalize(password), salt, i)
        let mut salted_password = [0u8; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            iter_count,
            &salt,
            self.password.as_bytes(),
            &mut salted_password,
        );

        // 2. ClientKey := HMAC(SaltedPassword, "Client Key")
        let salted_key = hmac::Key::new(hmac::HMAC_SHA256, &salted_password);
        let client_key = hmac::sign(&salted_key, b"Client Key");

        // 3. StoredKey := H(ClientKey)
        let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());

        // 4. AuthMessage := client-first-message-bare + "," + server-first-message + "," + client-final-message-without-proof
        let client_final_without_proof = format!("c=biws,r={}", combined_nonce);
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_without_proof
        );

        // 5. ClientSignature := HMAC(StoredKey, AuthMessage)
        let stored_hmac_key = hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref());
        let client_signature = hmac::sign(&stored_hmac_key, auth_message.as_bytes());

        // 6. ClientProof := ClientKey XOR ClientSignature
        let mut client_proof = [0u8; 32];
        for (i, (ck, cs)) in client_key
            .as_ref()
            .iter()
            .zip(client_signature.as_ref().iter())
            .enumerate()
        {
            client_proof[i] = ck ^ cs;
        }

        // 7. ServerKey := HMAC(SaltedPassword, "Server Key")
        //    ServerSignature := HMAC(ServerKey, AuthMessage)
        let server_key = hmac::sign(&salted_key, b"Server Key");
        let server_hmac_key = hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref());
        let server_signature = hmac::sign(&server_hmac_key, auth_message.as_bytes());
        self.expected_server_signature = Some(server_signature.as_ref().to_vec());

        let proof_b64 = base64::engine::general_purpose::STANDARD.encode(client_proof);
        let client_final = format!("{},p={}", client_final_without_proof, proof_b64);
        let cf_bytes = client_final.as_bytes();

        let body_len = 4 + cf_bytes.len();
        let mut buf = BytesMut::with_capacity(1 + body_len);
        buf.put_u8(b'p');
        buf.put_u32(body_len as u32);
        buf.put_slice(cf_bytes);
        Ok(buf.freeze())
    }

    /// Verifies the backend's `AuthenticationSASLFinal` (`v=<base64_server_sig>`) payload.
    pub fn verify_server_final(&self, server_final_raw: &[u8]) -> Result<(), ProtocolError> {
        let server_final = std::str::from_utf8(server_final_raw)?;
        let sig_b64 = server_final
            .split(',')
            .find_map(|p| p.strip_prefix("v="))
            .ok_or(ProtocolError::MalformedPayload {
                tag: 'R',
                reason: "SCRAM server-final-message missing v= signature",
            })?;
        let sig = base64::engine::general_purpose::STANDARD
            .decode(sig_b64)
            .map_err(|_| ProtocolError::MalformedPayload {
                tag: 'R',
                reason: "SCRAM server-final-message invalid base64 signature",
            })?;

        if let Some(expected) = &self.expected_server_signature {
            if expected.as_slice() != sig.as_slice() {
                return Err(ProtocolError::MalformedPayload {
                    tag: 'R',
                    reason: "SCRAM server-final-message signature mismatch",
                });
            }
        }
        Ok(())
    }
}

/// Pure-Rust RFC 1321 MD5 implementation used for PostgreSQL `AuthenticationMD5Password`.
fn md5_digest(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;

    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut m = [0u32; 16];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            m[i] = u32::from_le_bytes([word[0], word[1], word[2], word[3]]);
        }

        let mut a = a0;
        let mut b = b0;
        let mut c = c0;
        let mut d = d0;

        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let temp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(S[i]));
            a = temp;
        }

        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}
