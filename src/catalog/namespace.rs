//! Addressing: `<root-url>/<namespace>/<index>/`, name rules, and delimited listing.

use crate::catalog::root::RootFile;
use crate::storage::Store;
use crate::{Error, Result};

/// Checks a namespace or index name against `[a-z0-9_-]{1,64}`.
pub fn validate_name(name: &str) -> Result<()> {
    let ok = (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "name {name:?} must match [a-z0-9_-]{{1,64}}"
        )))
    }
}

/// A root URL: the store that holds every namespace under it.
#[derive(Clone, Debug)]
pub struct Root {
    store: Store,
}

impl Root {
    /// Opens a root URL (`file://…`; `s3://…` from P2.1).
    pub fn open(url: &str) -> Result<Root> {
        Ok(Root {
            store: Store::open(url)?,
        })
    }

    /// A root over an open store, so roles share its counters.
    pub fn from_store(store: Store) -> Root {
        Root { store }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn namespace(&self, name: &str) -> Result<Namespace> {
        validate_name(name)?;
        Ok(Namespace {
            store: self.store.clone(),
            name: name.to_string(),
        })
    }

    /// Namespaces under the root: one delimited LIST, keeping valid names.
    pub async fn namespaces(&self) -> Result<Vec<String>> {
        child_dirs(&self.store, "").await
    }
}

/// A namespace: a prefix that groups indexes, with no metadata of its own.
#[derive(Clone, Debug)]
pub struct Namespace {
    store: Store,
    name: String,
}

impl Namespace {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn index(&self, name: &str) -> Result<IndexRef> {
        validate_name(name)?;
        Ok(IndexRef {
            store: self.store.clone(),
            namespace: self.name.clone(),
            name: name.to_string(),
        })
    }

    /// Indexes in the namespace: a delimited LIST, keeping prefixes that have a `root.json`.
    pub async fn indexes(&self) -> Result<Vec<String>> {
        let mut out = vec![];
        for name in child_dirs(&self.store, &format!("{}/", self.name)).await? {
            let root = self.index(&name)?.root_file();
            if self.store.stat(root.key()).await?.is_some() {
                out.push(name);
            }
        }
        Ok(out)
    }
}

/// The address of one index: `<root-url>/<namespace>/<index>/`.
#[derive(Clone, Debug)]
pub struct IndexRef {
    store: Store,
    namespace: String,
    name: String,
}

impl IndexRef {
    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The key prefix `<namespace>/<index>/`.
    pub fn prefix(&self) -> String {
        format!("{}/{}/", self.namespace, self.name)
    }

    /// The index URL, without a trailing slash; it is the iceberg table location.
    pub fn url(&self) -> String {
        self.store
            .url_of(&format!("{}/{}", self.namespace, self.name))
    }

    pub fn root_file(&self) -> RootFile {
        RootFile::new(self.store.clone(), &self.prefix())
    }
}

/// Names of the valid child prefixes of `prefix`, sorted.
async fn child_dirs(store: &Store, prefix: &str) -> Result<Vec<String>> {
    let mut names: Vec<String> = store
        .list(prefix)
        .await?
        .into_iter()
        .filter(|e| e.is_dir)
        .filter_map(|e| {
            let name = e.key.strip_prefix(prefix)?.strip_suffix('/')?.to_string();
            validate_name(&name).is_ok().then_some(name)
        })
        .collect();
    names.sort();
    Ok(names)
}
