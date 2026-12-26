//! GCS clients authenticate with JWTs signed by a service-account key.
//!
//! Some exchange the JWT for an access token first, others use it directly. The
//! token handed out in the first case is the JWT itself: it already is a signed,
//! short-lived proof, so there is nothing to store or to lose on a restart.

use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::rsa::{KeyPair, KeySize};
use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::storage::Storage;

/// Clients ask for one hour; anything much longer is not from an SDK.
const MAX_LIFETIME: u64 = 60 * 60 + 5 * 60;

/// What shelfgate keeps of an issued key.
#[derive(Serialize, Deserialize)]
struct StoredKey {
    user: String,
    client_email: String,
    /// PKCS#1, base64.
    public_key: String,
}

#[derive(Deserialize)]
struct Claims {
    exp: u64,
}

pub struct Token {
    pub user: String,
    pub expires_in: u64,
}

fn key_path(storage: &Storage, id: &str) -> Option<PathBuf> {
    // The ID comes from the token, before anything is verified.
    let id = Uuid::try_parse(id).ok()?.simple();
    Some(storage.system_dir("gcs-keys").join(format!("{id}.json")))
}

/// Issues a key for `user` and returns the service-account file for the client.
/// The private key is not stored.
pub fn create_key(
    storage: &Storage,
    user: &str,
    endpoint: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let endpoint = endpoint.trim_end_matches('/');
    if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
        return Err("the endpoint must start with http:// or https://".into());
    }
    let id = Uuid::new_v4().simple().to_string();
    let client_email = format!("{id}@shelfgate.local");
    let pair = KeyPair::generate(KeySize::Rsa2048)?;
    let stored = StoredKey {
        user: user.to_owned(),
        client_email: client_email.clone(),
        public_key: BASE64_STANDARD.encode(pair.public_key().as_ref()),
    };
    let path = key_path(storage, &id).ok_or("invalid key ID")?;
    let mut file = fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?;
    file.write_all(&serde_json::to_vec(&stored)?)?;
    file.sync_all()?;

    let body = BASE64_STANDARD.encode(pair.as_der()?.as_ref());
    let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n"); // gitleaks:allow
    for line in body.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(line)?);
        pem.push('\n');
    }
    pem.push_str("-----END PRIVATE KEY-----\n");
    Ok(serde_json::to_string_pretty(&json!({
        "type": "service_account",
        "project_id": "shelfgate",
        "private_key_id": id,
        "private_key": pem,
        "client_email": client_email,
        "client_id": id,
        "auth_uri": format!("{endpoint}/auth"),
        "token_uri": format!("{endpoint}/token"),
        "universe_domain": "googleapis.com",
    }))?)
}

fn stored_key(storage: &Storage, id: &str) -> Option<StoredKey> {
    serde_json::from_slice(&fs::read(key_path(storage, id)?).ok()?).ok()
}

/// The key ID is also the first half of the address, see [`create_key`].
fn key_of(storage: &Storage, client_email: &str) -> Option<StoredKey> {
    stored_key(storage, client_email.split_once('@')?.0).filter(|key| key.client_email == client_email)
}

/// Returns the user whose key signed `message`, or `None` if `client_email` did not sign it.
pub fn verify_signature(
    storage: &Storage,
    client_email: &str,
    message: &[u8],
    signature: &[u8],
) -> Option<String> {
    let stored = key_of(storage, client_email)?;
    let key = BASE64_STANDARD.decode(&stored.public_key).ok()?;
    let key = UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key);
    key.verify(message, signature).ok().map(|()| stored.user)
}

/// Returns whom a JWT belongs to, or `None` if it proves nothing.
pub fn verify(storage: &Storage, token: &str) -> Option<Token> {
    let stored = stored_key(storage, &decode_header(token).ok()?.kid?)?;
    let key = DecodingKey::from_rsa_der(&BASE64_STANDARD.decode(&stored.public_key).ok()?);
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[&stored.client_email]);
    validation.set_required_spec_claims(&["exp", "iss"]);
    // SDKs disagree on the audience. The key exists only for this server, so
    // a token signed with it cannot have been meant for another one.
    validation.validate_aud = false;
    let claims = decode::<Claims>(token, &key, &validation).ok()?.claims;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    let expires_in = claims.exp.saturating_sub(now);
    (expires_in <= MAX_LIFETIME).then_some(Token { user: stored.user, expires_in })
}

#[cfg(test)]
mod tests {
    use jsonwebtoken::{EncodingKey, Header, encode};

    use super::*;

    fn now() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
    }

    fn sign(file: &serde_json::Value, kid: &str, claims: serde_json::Value) -> String {
        let pem = file["private_key"].as_str().unwrap();
        let body: String = pem.lines().filter(|l| !l.starts_with("---")).collect();
        let der = BASE64_STANDARD.decode(body).unwrap();
        // PKCS#8 wraps the PKCS#1 key after a fixed 26-byte header for RSA-2048.
        let key = EncodingKey::from_rsa_der(&der[26..]);
        encode(&Header { kid: Some(kid.into()), ..Header::new(Algorithm::RS256) }, &claims, &key).unwrap()
    }

    #[test]
    fn only_current_tokens_of_issued_keys_are_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let create = || -> serde_json::Value {
            serde_json::from_str(&create_key(&storage, "bob", "http://localhost:9001/").unwrap()).unwrap()
        };
        let (file, other) = (create(), create());
        assert_eq!(file["token_uri"], "http://localhost:9001/token");
        let (kid, iss) = (file["private_key_id"].as_str().unwrap(), file["client_email"].as_str().unwrap());
        let claims = |exp: u64| json!({"iss": iss, "aud": "x", "exp": exp});

        let good = sign(&file, kid, claims(now() + 3600));
        assert_eq!(verify(&storage, &good).unwrap().user, "bob");
        for bad in [
            sign(&file, kid, claims(now() - 3600)),
            sign(&file, kid, claims(now() + 86400)),
            sign(&file, kid, json!({"iss": "someone", "exp": now() + 60})),
            sign(&file, kid, json!({"iss": iss})),
            sign(&other, kid, claims(now() + 60)),
            sign(&file, "../../secret", claims(now() + 60)),
            "a.b.c".to_owned(),
            String::new(),
        ] {
            assert!(verify(&storage, &bad).is_none(), "{bad}");
        }
        fs::remove_file(key_path(&storage, kid).unwrap()).unwrap();
        assert!(verify(&storage, &good).is_none(), "removing the file revokes the key");
    }
}
