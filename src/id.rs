use sha2::{Digest, Sha256};
use std::fmt::{Display, Formatter};

/// Kubernetes identifier built from a _name_ and _namespace_ identifier,
/// with an additional hash appended for collision resistance in case
/// any of the source identifiers are too similar.
///
/// The returned identifier has a maximum length of 30, and has the format
/// `<namespace>-<name>-<hash>`, where the components are truncated.
pub struct ShortID(String);

impl ShortID {
    pub fn new(name: impl AsRef<str>, namespace: impl AsRef<str>) -> Self {
        const NAME_LENGTH: usize = 11;
        const NAMESPACE_LENGTH: usize = 11;
        const HASH_LENGTH: usize = 6;

        let name = name.as_ref();
        let namespace = namespace.as_ref();

        let mut hasher = Sha256::new();
        hasher.update(name.as_bytes());
        hasher.update(namespace.as_bytes());
        let hash = hasher.finalize();
        let hash_string = hex::encode(hash.as_slice());

        let short_name = Self::shorten(name, NAME_LENGTH);
        let short_namespace = Self::shorten(namespace, NAMESPACE_LENGTH);
        let short_hash = Self::shorten(hash_string, HASH_LENGTH);

        Self(format!("{short_namespace}-{short_name}-{short_hash}"))
    }

    fn shorten(input: impl AsRef<str>, max_length: usize) -> String {
        input
            .as_ref()
            .chars()
            .filter(|c| *c != '-')
            .take(max_length)
            .collect()
    }
}

impl Display for ShortID {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl AsRef<str> for ShortID {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use crate::id::ShortID;

    #[test]
    fn test_short_id_short() {
        let id = ShortID::new("foo", "bar");
        assert_eq!(id.as_ref(), "bar-foo-c3ab8f");
    }

    #[test]
    fn test_short_id_long() {
        let id = ShortID::new("loremipsumdolor", "sitametconsecteur");
        assert_eq!(id.as_ref(), "sitametcons-loremipsumd-f3788b");
    }
}
