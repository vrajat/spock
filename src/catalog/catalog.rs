//! `SpockCatalog`: iceberg's `Catalog` over `root.json`, with no catalog service.
//!
//! A table is one index: namespace `[<namespace>]`, name `<index>`.

use std::collections::HashMap;

use async_trait::async_trait;
use bytes::Bytes;
use iceberg::io::FileIO;
use iceberg::spec::{FormatVersion, TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, ErrorKind, Namespace as IcebergNamespace, NamespaceIdent, Runtime, TableCommit,
    TableCreation, TableIdent,
};

use crate::catalog::namespace::{IndexRef, Root};
use crate::catalog::root::Head;
use crate::storage::iceberg_io;
use crate::{Error, Result};

/// iceberg `Catalog` over one spock root. Commits are a new metadata file plus a root CAS.
#[derive(Clone, Debug)]
pub struct SpockCatalog {
    root: Root,
    file_io: FileIO,
}

impl SpockCatalog {
    pub fn new(root: Root) -> SpockCatalog {
        let file_io = iceberg_io::file_io(root.store());
        SpockCatalog { root, file_io }
    }

    pub(crate) fn for_reader(
        root: Root,
        metadata_cache_bytes: usize,
        disk: Option<crate::index::SegmentCache>,
    ) -> SpockCatalog {
        let file_io = iceberg_io::reader_file_io(root.store(), metadata_cache_bytes, disk);
        SpockCatalog { root, file_io }
    }

    pub fn root(&self) -> &Root {
        &self.root
    }

    /// The `FileIO` of this root; its requests count in the root store's counters.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// The index a table identifier names.
    pub fn index(&self, ident: &TableIdent) -> Result<IndexRef> {
        self.root
            .namespace(namespace_name(ident.namespace())?)?
            .index(ident.name())
    }

    /// The table identifier of an index.
    pub fn ident(index: &IndexRef) -> TableIdent {
        TableIdent::new(
            NamespaceIdent::new(index.namespace().to_string()),
            index.name().to_string(),
        )
    }

    /// Reads the head and the metadata it names (two GETs); `NotFound` if there is no index.
    async fn load(&self, index: &IndexRef) -> Result<(Head, TableMetadata)> {
        let head = index
            .root_file()
            .read()
            .await?
            .ok_or_else(|| Error::NotFound(index.url()))?;
        let metadata =
            TableMetadata::read_from(&self.file_io, &head.pointer.metadata_location).await?;
        Ok((head, metadata))
    }

    /// The table that `head` names (one GET): for a reader that has read the root itself.
    pub async fn table_at(&self, index: &IndexRef, head: &Head) -> Result<Table> {
        let location = head.pointer.metadata_location.clone();
        let metadata = TableMetadata::read_from(&self.file_io, &location).await?;
        self.table(index, metadata, location)
    }

    /// The head of an index and the table it names (two GETs): the base of a commit.
    pub async fn head(&self, index: &IndexRef) -> Result<(Head, Table)> {
        let (head, metadata) = self.load(index).await?;
        let location = head.pointer.metadata_location.clone();
        Ok((head, self.table(index, metadata, location)?))
    }

    /// Commits `metadata` on `base`: writes it under a new name, then CASes the root.
    /// A lost race is `Conflict`; retry and rebase belong to the caller.
    pub async fn commit(
        &self,
        index: &IndexRef,
        base: &Head,
        metadata: TableMetadata,
    ) -> Result<Table> {
        let location = self.write_metadata(index, &metadata).await?;
        index.root_file().cas(base, location.clone()).await?;
        self.table(index, metadata, location)
    }

    /// Writes `metadata` to `metadata/<uuid>.metadata.json` and returns its location.
    async fn write_metadata(&self, index: &IndexRef, metadata: &TableMetadata) -> Result<String> {
        let location = format!(
            "{}/metadata/{}.metadata.json",
            index.url(),
            uuid::Uuid::new_v4()
        );
        let json = Bytes::from(serde_json::to_vec(metadata)?);
        self.file_io.new_output(&location)?.write(json).await?;
        Ok(location)
    }

    fn table(&self, index: &IndexRef, metadata: TableMetadata, location: String) -> Result<Table> {
        Ok(Table::builder()
            .identifier(Self::ident(index))
            .metadata(metadata)
            .metadata_location(location)
            .file_io(self.file_io.clone())
            .runtime(Runtime::try_current()?)
            .build()?)
    }

    async fn create(&self, ns: &NamespaceIdent, mut creation: TableCreation) -> Result<Table> {
        let index = self
            .root
            .namespace(namespace_name(ns)?)?
            .index(&creation.name)?;
        if index.root_file().read().await?.is_some() {
            return Err(Error::AlreadyExists(index.url()));
        }
        match &creation.location {
            Some(l) if l.trim_end_matches('/') != index.url() => {
                return Err(Error::Invalid(format!(
                    "table location {l} is not {}",
                    index.url()
                )));
            }
            _ => creation.location = Some(index.url()),
        }
        creation.format_version = FormatVersion::V3;
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let location = self.write_metadata(&index, &metadata).await?;
        index.root_file().create(location.clone()).await?;
        self.table(&index, metadata, location)
    }

    /// Applies the commit to the head, writes the new metadata, then CASes the root.
    async fn update(&self, mut commit: TableCommit) -> Result<Table> {
        let index = self.index(commit.identifier())?;
        let (head, base) = self.load(&index).await?;
        for requirement in commit.take_requirements() {
            requirement.check(Some(&base))?;
        }
        let updates = commit.take_updates();
        if updates.is_empty() {
            // Nothing to change: no new metadata file, no root CAS.
            let location = head.pointer.metadata_location.clone();
            return self.table(&index, base, location);
        }
        let base_location = head.pointer.metadata_location.clone();
        let mut builder = base.into_builder(Some(base_location));
        for update in updates {
            builder = update.apply(builder)?;
        }
        let metadata = builder.build()?.metadata;
        self.commit(&index, &head, metadata).await
    }
}

/// The single-level namespace name of an iceberg namespace.
fn namespace_name(ns: &NamespaceIdent) -> Result<&str> {
    match ns.as_ref().as_slice() {
        [name] => Ok(name.as_str()),
        _ => Err(Error::Invalid(format!(
            "namespace must have one level: {ns:?}"
        ))),
    }
}

fn unsupported<T>(op: &str) -> iceberg::Result<T> {
    Err(iceberg::Error::new(
        ErrorKind::FeatureUnsupported,
        format!("SpockCatalog does not support {op}"),
    ))
}

#[async_trait]
impl Catalog for SpockCatalog {
    async fn list_namespaces(
        &self,
        _parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        unsupported("list_namespaces")
    }

    async fn create_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<IcebergNamespace> {
        unsupported("create_namespace")
    }

    async fn get_namespace(
        &self,
        _namespace: &NamespaceIdent,
    ) -> iceberg::Result<IcebergNamespace> {
        unsupported("get_namespace")
    }

    async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        unsupported("namespace_exists")
    }

    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        unsupported("update_namespace")
    }

    async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
        unsupported("drop_namespace")
    }

    /// Indexes in the namespace, by delimited listing.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        let ns = self.root.namespace(namespace_name(namespace)?)?;
        let names = ns.indexes().await?;
        Ok(names
            .into_iter()
            .map(|name| TableIdent::new(namespace.clone(), name))
            .collect())
    }

    /// Creates a v3 table at the index URL: the first metadata file, then `root.json`.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        Ok(self.create(namespace, creation).await?)
    }

    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let index = self.index(ident)?;
        let (head, metadata) = self.load(&index).await?;
        Ok(self.table(&index, metadata, head.pointer.metadata_location)?)
    }

    async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        unsupported("drop_table")
    }

    async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
        unsupported("purge_table")
    }

    async fn table_exists(&self, ident: &TableIdent) -> iceberg::Result<bool> {
        Ok(self.index(ident)?.root_file().read().await?.is_some())
    }

    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
        unsupported("rename_table")
    }

    async fn register_table(
        &self,
        _table: &TableIdent,
        _metadata_location: String,
    ) -> iceberg::Result<Table> {
        unsupported("register_table")
    }

    /// Commits through the root CAS; a lost race is a retryable `CatalogCommitConflicts`.
    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        Ok(self.update(commit).await?)
    }
}
