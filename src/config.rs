//! Users and what they may do.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use serde::Deserialize;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    #[default]
    None,
    Read,
    /// Includes [`Access::Read`].
    Write,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    #[serde(default)]
    users: Vec<UserEntry>,
    #[serde(default)]
    anonymous: AnonymousEntry,
    #[serde(default)]
    cors: CorsEntry,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UserEntry {
    access_key: String,
    secret_key: String,
    #[serde(default)]
    access: Access,
    #[serde(default)]
    buckets: BTreeMap<String, Access>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnonymousEntry {
    #[serde(default)]
    buckets: BTreeMap<String, Access>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CorsEntry {
    #[serde(default)]
    origins: Vec<String>,
}

/// Whether browsers could send this as `Origin`; they compare it literally.
fn is_origin(origin: &str) -> bool {
    origin.split_once("://").is_some_and(|(scheme, host)| {
        !scheme.is_empty()
            && scheme.bytes().all(|b| b.is_ascii_lowercase() || matches!(b, b'0'..=b'9' | b'+' | b'-' | b'.'))
            && !host.is_empty()
            && host.bytes().all(|b| {
                b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(b, b'.' | b'-' | b'_' | b':' | b'[' | b']')
            })
    })
}

/// Without the offending line, which may contain a secret key.
fn describe(path: &Path, text: &str, error: &toml::de::Error) -> String {
    let start = error.span().map_or(0, |s| s.start);
    let line = text.bytes().take(start).filter(|b| *b == b'\n').count() + 1;
    format!("{}, line {line}: {}", path.display(), error.message())
}

struct Grants {
    default: Access,
    buckets: BTreeMap<String, Access>,
}

impl Grants {
    fn on(&self, bucket: Option<&str>) -> Access {
        bucket.and_then(|b| self.buckets.get(b)).copied().unwrap_or(self.default)
    }
}

struct User {
    secret_key: String,
    grants: Grants,
}

pub struct Users {
    users: HashMap<String, User>,
    anonymous: Grants,
    origins: Vec<String>,
}

impl Users {
    /// Combines the administrator from the environment with the users of a config file.
    pub fn load(admin: Option<(String, String)>, file: Option<&Path>) -> Result<Self, String> {
        let config = match file {
            Some(path) => {
                let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
                toml::from_str(&text).map_err(|e| describe(path, &text, &e))?
            }
            None => ConfigFile::default(),
        };
        let admin = admin.map(|(access_key, secret_key)| UserEntry {
            access_key,
            secret_key,
            access: Access::Write,
            buckets: BTreeMap::new(),
        });
        let mut users = HashMap::new();
        for entry in admin.into_iter().chain(config.users) {
            // `/` and `,` delimit the access key inside a signature header.
            if entry.access_key.len() < 3 || entry.access_key.contains(['/', ',', '=', ' ']) {
                return Err(format!(
                    "access key {:?} is too short or has a '/', ',', '=' or space",
                    entry.access_key
                ));
            }
            if entry.secret_key.len() < 8 {
                return Err(format!("the secret key of {:?} is shorter than 8 characters", entry.access_key));
            }
            let grants = Grants { default: entry.access, buckets: entry.buckets };
            if users.insert(entry.access_key.clone(), User { secret_key: entry.secret_key, grants }).is_some()
            {
                return Err(format!("access key {:?} is defined twice", entry.access_key));
            }
        }
        if users.is_empty() {
            return Err(
                "no users: set SHELFGATE_ACCESS_KEY and SHELFGATE_SECRET_KEY, or SHELFGATE_CONFIG".into()
            );
        }
        let origins = config.cors.origins;
        if let Some(wrong) = origins.iter().find(|o| *o != "*" && !is_origin(o)) {
            return Err(format!(
                "the CORS origin {wrong:?} is neither \"*\" nor like \"https://app.example.com\", in lower case and without a path"
            ));
        }
        let anonymous = Grants { default: Access::None, buckets: config.anonymous.buckets };
        Ok(Self { users, anonymous, origins })
    }

    pub fn secret_key(&self, access_key: &str) -> Option<&str> {
        self.users.get(access_key).map(|u| u.secret_key.as_str())
    }

    /// Whether scripts from any other site may use this server.
    pub fn has_origins(&self) -> bool {
        !self.origins.is_empty()
    }

    pub fn allows_origin(&self, origin: &str) -> bool {
        self.origins.iter().any(|o| o == "*" || o == origin)
    }

    /// Whether a user (`None`: anonymous) may do something. Without a bucket this
    /// asks about the whole server, for example to create buckets.
    pub fn allows(&self, user: Option<&str>, bucket: Option<&str>, need: Access) -> bool {
        let grants = match user {
            Some(name) => self.users.get(name).map(|u| &u.grants),
            None => Some(&self.anonymous),
        };
        grants.is_some_and(|g| g.on(bucket) >= need)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(text: &str) -> Result<Users, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.toml");
        std::fs::write(&path, text).unwrap();
        Users::load(None, Some(&path))
    }

    const USER: &str = "[[users]]\naccess_key = 'bob'\nsecret_key = 'bobsecret'\n";

    #[test]
    fn grants() {
        let users = load(&format!(
            "{USER}access = 'read'\nbuckets = {{ inbox = 'write', private = 'none' }}\n[anonymous]\nbuckets = {{ www = 'read' }}"
        ))
        .unwrap();
        let bob = Some("bob");
        assert!(users.allows(bob, Some("any"), Access::Read));
        assert!(!users.allows(bob, Some("any"), Access::Write));
        assert!(users.allows(bob, Some("inbox"), Access::Write));
        assert!(!users.allows(bob, Some("private"), Access::Read));
        assert!(!users.allows(bob, None, Access::Write));
        assert!(users.allows(None, Some("www"), Access::Read));
        assert!(!users.allows(None, Some("www"), Access::Write));
        assert!(!users.allows(None, Some("any"), Access::Read));
        assert!(!users.allows(Some("eve"), Some("www"), Access::Read));
    }

    #[test]
    fn errors_do_not_reveal_secrets() {
        for text in ["\nusers = [{ secret_key = 'hunter2', x = 1 }]", "\nsecret_key = 'hunter2' x"] {
            let error = load(text).err().unwrap();
            assert!(error.contains("line 2") && !error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn a_user_has_no_access_unless_granted() {
        assert!(!load(USER).unwrap().allows(Some("bob"), Some("any"), Access::Read));
    }

    #[test]
    fn origins() {
        let users = load(&format!("{USER}[cors]\norigins = ['http://localhost:3000']")).unwrap();
        assert!(users.allows_origin("http://localhost:3000"));
        assert!(!users.allows_origin("http://localhost") && !users.allows_origin("null"));
        let users = load(&format!("{USER}[cors]\norigins = ['*']")).unwrap();
        assert!(users.allows_origin("http://localhost") && users.allows_origin("null"));
        assert!(!load(USER).unwrap().allows_origin("http://localhost"));
    }

    #[test]
    fn mistakes_are_refused() {
        for text in [
            "".to_owned(),
            format!("{USER}acess = 'read'"),
            format!("{USER}access = 'admin'"),
            format!("{USER}{USER}"),
            "[[users]]\naccess_key = 'bob'\nsecret_key = 'short'".to_owned(),
            "[[users]]\naccess_key = 'b/b'\nsecret_key = 'bobsecret'".to_owned(),
            format!("{USER}[cors]\norigins = ['app.example']"),
            format!("{USER}[cors]\norigins = ['https://']"),
            format!("{USER}[cors]\norigins = ['https://app.example/']"),
            format!("{USER}[cors]\norigins = ['https://App.example']"),
            format!("{USER}[cors]\norigins = ['https://*.app.example']"),
            format!("{USER}[cors]\norigins = ['https://app.example, https://b.example']"),
        ] {
            assert!(load(&text).is_err(), "{text}");
        }
    }
}
