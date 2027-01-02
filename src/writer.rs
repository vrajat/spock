//! The writer: one full load of one batch file into an index (pass 1, head and batch-id
//! check, resolve, pass 2, upload, native delete files, commit, rebase on conflict).
//!
//! Readers see the batch only when the root CAS succeeds; files of a failed run are orphans.

#[cfg(feature = "ingest")]
pub mod ingest;

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iceberg::spec::{NestedField, PartitionSpec, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation};
use roaring::RoaringTreemap;
use serde::Deserialize;

use crate::catalog::{IndexRef, Root, SpockCatalog};
pub use crate::failpoint::{Action, Pause};
use crate::format::analysis::AnalyzerConfig;
use crate::format::schema::{
    ANALYZER_PROPERTY, Doc, FORMAT_PROPERTY, FORMAT_VERSION, PartitionGranularity,
    TIMESTAMP_PROPERTY, TimestampConfig,
};
use crate::format::segment::{self, BuildConfig};
use crate::format::synonyms::{SYNONYMS_PROPERTY, SynonymConfig};
use crate::ingest::batch::{BatchOptions, BatchReader, DEFAULT_MAX_LINE_BYTES, Entry, Op};
use crate::ingest::plan::{OpKind, Plan};
use crate::table::settle::settle;
use crate::table::snapshot::{Batch, LAST_BATCH_ID, SnapshotBuilder, live_segments_at_counted};
use crate::{Error, Result};

/// Table property set to `"true"` when `spock ingest` manages the index.
pub const INGEST_MANAGED: &str = "spock.ingest-managed";

/// The last committed batch id stored on `table`, or `None` when none has been recorded.
pub(crate) fn last_batch_id(table: &Table) -> Result<Option<u64>> {
    let Some(value) = table.metadata().properties().get(LAST_BATCH_ID) else {
        return Ok(None);
    };
    value
        .parse()
        .map(Some)
        .map_err(|_| Error::Invalid(format!("{LAST_BATCH_ID} is {value:?}")))
}

/// Smallest `heap_mib` the segment build accepts.
pub const MIN_HEAP_MIB: usize = 46;

/// A step of a load, where a [`Failpoint`] can act.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// After pass 1.
    Plan,
    /// After the head is read and the batch id checked.
    Head,
    /// After the ids are resolved against the head.
    Resolve,
    /// After pass 2 built the segment.
    Build,
    /// After the segment is uploaded.
    Upload,
    /// Right before the commit starts.
    BeforeCommit,
    /// After a successful commit, as if the response was lost: the error is unclear.
    AfterCommit,
}
/// Failpoint configured for a writer step.
pub type Failpoint = crate::failpoint::Failpoint<Step>;

/// Writer settings.
#[derive(Clone, Debug)]
pub struct WriterConfig {
    /// Tantivy indexing heap of the segment build; at least [`MIN_HEAP_MIB`] (46). The build
    /// keeps 16 MiB for fixed overhead and splits the rest between arena and queue.
    pub heap_mib: usize,
    /// Longest batch line in bytes.
    pub max_line_bytes: usize,
    /// Accept a batch id that is not greater than the index's last one (FR8).
    pub force: bool,
    /// Append without resolving ids against existing segments. Ids must be unique across
    /// batches; append-only mode does not detect duplicates from earlier batches.
    pub append_only: bool,
    /// Most commit attempts (the first and the rebases) before giving up with `Conflict`.
    pub max_attempts: u32,
    /// Block cache of the view that resolves ids, in MiB.
    pub resolve_cache_mib: usize,
    /// Where a stdin batch is copied; the system temp dir if `None`.
    pub temp_dir: Option<PathBuf>,
    /// Test hook.
    pub failpoint: Option<Failpoint>,
}

impl Default for WriterConfig {
    fn default() -> Self {
        WriterConfig {
            heap_mib: 256,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            force: false,
            append_only: false,
            max_attempts: 32,
            resolve_cache_mib: 32,
            temp_dir: None,
            failpoint: None,
        }
    }
}

/// What a load did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadReport {
    pub batch_id: u64,
    pub snapshot_id: i64,
    /// Ops in the batch, before last-wins.
    pub ops: u64,
    /// Docs in the new segment.
    pub upserts: u64,
    /// Distinct ids whose last op deletes them.
    pub deletes: u64,
    /// Docs marked deleted in older segments (replaced or deleted).
    pub replaced: u64,
    /// URL of the new segment, if the batch upserts anything.
    pub segment: Option<String>,
    /// URLs of all newly written segment files.
    pub segments: Vec<String>,
    /// Commit attempts: 1 plus the rebases.
    pub attempts: u32,
    /// The index's persisted analyzer configuration.
    pub analyzer: AnalyzerConfig,
}

/// A segment built and uploaded once, reused by every commit attempt.
struct Uploaded {
    file: iceberg::spec::DataFile,
    url: String,
}

#[derive(Deserialize)]
struct SpoolRecord {
    doc: Doc,
    timestamp: Option<i64>,
}

struct PartitionSpools {
    _dir: tempfile::TempDir,
    paths: Vec<(Option<i32>, PathBuf)>,
}

/// Loads batches into one index.
pub struct Writer {
    index: IndexRef,
    catalog: SpockCatalog,
    config: WriterConfig,
}

impl Writer {
    pub fn new(index: &IndexRef, config: WriterConfig) -> Writer {
        let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
        Writer {
            index: index.clone(),
            catalog,
            config,
        }
    }

    /// Creates an empty index with `spock.format=1` and the legacy
    /// `spock.analyzer=default-v1`. `AlreadyExists` if an index with the same configuration
    /// exists; `Invalid` if an existing index has a different analyzer configuration, because
    /// index-time analysis is immutable and changing it requires a new index.
    pub async fn create_index(index: &IndexRef) -> Result<()> {
        Self::create_index_with(index, &AnalyzerConfig::legacy()).await
    }

    /// Creates an empty index with `spock.format=1` and `analyzers` persisted in the
    /// `spock.analyzer` property. The configuration is validated before anything is written.
    /// An existing index with the same configuration is `AlreadyExists`; a different one is
    /// `Invalid` (analysis is immutable per index).
    pub async fn create_index_with(index: &IndexRef, analyzers: &AnalyzerConfig) -> Result<()> {
        Self::create_index_with_synonyms(index, analyzers, &SynonymConfig::default()).await
    }

    /// [`Writer::create_index_with`] with a query-time synonym dictionary persisted in the
    /// `spock.synonyms` property. The dictionary is validated against `analyzers` before
    /// anything is written.
    pub async fn create_index_with_synonyms(
        index: &IndexRef,
        analyzers: &AnalyzerConfig,
        synonyms: &SynonymConfig,
    ) -> Result<()> {
        Self::create_index_with_timestamp(index, analyzers, synonyms, &TimestampConfig::none())
            .await
    }

    /// [`Writer::create_index_with_synonyms`] with a timestamp-field contract persisted in the
    /// `spock.timestamp-field` property. The configuration is validated before anything is
    /// written. An existing index with the same configuration is `AlreadyExists`; a different
    /// timestamp field is `Invalid` (the contract is immutable per index).
    pub async fn create_index_with_timestamp(
        index: &IndexRef,
        analyzers: &AnalyzerConfig,
        synonyms: &SynonymConfig,
        timestamp: &TimestampConfig,
    ) -> Result<()> {
        Self::create_index_with_partitioning(
            index,
            analyzers,
            synonyms,
            timestamp,
            PartitionGranularity::None,
        )
        .await
    }

    pub async fn create_index_with_partitioning(
        index: &IndexRef,
        analyzers: &AnalyzerConfig,
        synonyms: &SynonymConfig,
        timestamp: &TimestampConfig,
        granularity: PartitionGranularity,
    ) -> Result<()> {
        analyzers.validate()?;
        synonyms.validate_against(analyzers)?;
        timestamp.validate()?;
        if granularity != PartitionGranularity::None && !timestamp.is_set() {
            return Err(Error::Invalid(
                "timestamp partitioning requires a timestamp field".into(),
            ));
        }
        let property = analyzers.property_value()?;
        let synonyms_property = synonyms.property_value()?;
        let timestamp_property = timestamp.property_value()?;
        let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
        if index.root_file().read().await?.is_some() {
            let (_, table) = catalog.head(index).await?;
            let properties = table.metadata().properties();
            let existing = AnalyzerConfig::from_property(
                properties.get(ANALYZER_PROPERTY).map(String::as_str),
            );
            match existing {
                Ok(existing) if &existing != analyzers => {
                    return Err(Error::Invalid(format!(
                        "{}: {ANALYZER_PROPERTY} is already set to a different analyzer configuration; \
                         index-time analysis is immutable, create a new index to change it",
                        index.url()
                    )));
                }
                Ok(_) => {}
                Err(e) => return Err(e),
            }
            let existing_timestamp = TimestampConfig::from_property(
                properties.get(TIMESTAMP_PROPERTY).map(String::as_str),
            );
            match existing_timestamp {
                Ok(existing) if &existing != timestamp => {
                    return Err(Error::Invalid(format!(
                        "{}: {TIMESTAMP_PROPERTY} is already set to a different timestamp field \
                         ({}); the timestamp contract is immutable, create a new index to change it",
                        index.url(),
                        existing.field().unwrap_or("none")
                    )));
                }
                Ok(_) => {}
                Err(e) => return Err(e),
            }
            let existing_partition =
                granularity_from_spec(table.metadata().default_partition_spec())?;
            if existing_partition != granularity {
                return Err(Error::Invalid(format!(
                    "{}: Iceberg partition spec is already {:?}; partitioning is immutable",
                    index.url(),
                    existing_partition
                )));
            }
            let existing_synonyms =
                SynonymConfig::from_property(properties.get(SYNONYMS_PROPERTY).map(String::as_str))
                    .and_then(|s| {
                        s.validate_against(analyzers)?;
                        Ok(s)
                    });
            return match existing_synonyms {
                Ok(existing) if &existing == synonyms => Err(Error::AlreadyExists(index.url())),
                Ok(_) => Err(Error::Invalid(format!(
                    "{}: {SYNONYMS_PROPERTY} is already set to a different synonym dictionary; \
                     synonyms are query-time rules, change them with Writer::set_synonyms",
                    index.url()
                ))),
                Err(e) => Err(e),
            };
        }
        let field =
            |id, name| NestedField::optional(id, name, Type::Primitive(PrimitiveType::String));
        let mut fields = vec![
            field(1, "id").into(),
            field(2, "title").into(),
            field(3, "body").into(),
            field(4, "url").into(),
        ];
        if timestamp.is_set() && granularity != PartitionGranularity::None {
            fields.push(
                NestedField::optional(
                    5,
                    timestamp.field().unwrap(),
                    Type::Primitive(PrimitiveType::Timestamptz),
                )
                .into(),
            );
        }
        let schema = Schema::builder().with_fields(fields).build()?;
        let mut properties = HashMap::from([
            (FORMAT_PROPERTY.to_string(), FORMAT_VERSION.to_string()),
            (ANALYZER_PROPERTY.to_string(), property),
        ]);
        if let Some(value) = synonyms_property {
            properties.insert(SYNONYMS_PROPERTY.to_string(), value);
        }
        if let Some(value) = timestamp_property {
            properties.insert(TIMESTAMP_PROPERTY.to_string(), value);
        }
        let partition_spec = match granularity {
            PartitionGranularity::Hour | PartitionGranularity::Day => {
                let transform = if granularity == PartitionGranularity::Hour {
                    Transform::Hour
                } else {
                    Transform::Day
                };
                Some(
                    PartitionSpec::builder(schema.clone())
                        .add_partition_field(
                            timestamp.field().unwrap(),
                            if timestamp.field() == Some("spock_partition") {
                                "spock_partition_value"
                            } else {
                                "spock_partition"
                            },
                            transform,
                        )?
                        .build()?
                        .into_unbound(),
                )
            }
            PartitionGranularity::None => None,
        };
        let creation = TableCreation::builder()
            .name(index.name().to_string())
            .schema(schema)
            .properties(properties)
            .partition_spec_opt(partition_spec)
            .build();
        catalog
            .create_table(
                &NamespaceIdent::new(index.namespace().to_string()),
                creation,
            )
            .await?;
        Ok(())
    }

    /// Replaces the query-time synonym dictionary in the index metadata. This creates a new
    /// metadata version without touching segments or index-time analysis: existing readers
    /// pick it up on `refresh`, and a reopened reader resolves it fresh. An empty dictionary
    /// removes the property. The dictionary is validated against the index's analyzer
    /// configuration before the commit.
    pub async fn set_synonyms(&self, synonyms: &SynonymConfig) -> Result<()> {
        for _ in 0..self.config.max_attempts {
            let (head, table) = self.catalog.head(&self.index).await?;
            let analyzers = AnalyzerConfig::from_property(
                table
                    .metadata()
                    .properties()
                    .get(ANALYZER_PROPERTY)
                    .map(String::as_str),
            )?;
            synonyms.validate_against(&analyzers)?;
            let value = synonyms.property_value()?;
            let base_location = head.pointer.metadata_location.clone();
            let mut builder = table.metadata().clone().into_builder(Some(base_location));
            builder = match value {
                Some(value) => builder
                    .set_properties(HashMap::from([(SYNONYMS_PROPERTY.to_string(), value)]))?,
                None => builder.remove_properties(&[SYNONYMS_PROPERTY.to_string()])?,
            };
            let metadata = builder.build()?.metadata;
            match self.catalog.commit(&self.index, &head, metadata).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Marks the index as managed by `spock ingest`, so direct loads reject writes unless
    /// forced. Retries the metadata commit on `Conflict`.
    #[cfg(feature = "ingest")]
    pub(crate) async fn mark_ingest_managed(&self) -> Result<()> {
        for _ in 0..self.config.max_attempts {
            let (head, table) = self.catalog.head(&self.index).await?;
            if table
                .metadata()
                .properties()
                .get(INGEST_MANAGED)
                .map(String::as_str)
                == Some("true")
            {
                return Ok(());
            }
            let base_location = head.pointer.metadata_location.clone();
            let mut builder = table.metadata().clone().into_builder(Some(base_location));
            builder = builder.set_properties(HashMap::from([(
                INGEST_MANAGED.to_string(),
                "true".to_string(),
            )]))?;
            let metadata = builder.build()?.metadata;
            match self.catalog.commit(&self.index, &head, metadata).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Loads the batch read from `input` (stdin): it is copied to a temp file first, because
    /// pass 2 reads it again.
    pub async fn load_reader<R: Read + Send + 'static>(
        &self,
        input: R,
        batch_id: u64,
    ) -> Result<LoadReport> {
        self.load_reader_inner(input, batch_id, false).await
    }

    /// [`Writer::load_reader`] for `spock ingest`: bypasses the ingest-managed guard.
    #[cfg(feature = "ingest")]
    pub(crate) async fn load_reader_ingest<R: Read + Send + 'static>(
        &self,
        input: R,
        batch_id: u64,
    ) -> Result<LoadReport> {
        self.load_reader_inner(input, batch_id, true).await
    }

    async fn load_reader_inner<R: Read + Send + 'static>(
        &self,
        input: R,
        batch_id: u64,
        allow_managed: bool,
    ) -> Result<LoadReport> {
        let dir = self.config.temp_dir.clone();
        let tmp = tokio::task::spawn_blocking(move || copy_to_temp(input, dir.as_deref()))
            .await
            .map_err(join_error)??;
        let result = self.load_inner(tmp.path(), batch_id, allow_managed).await;
        tokio::task::spawn_blocking(move || drop(tmp))
            .await
            .map_err(join_error)?;
        result
    }

    /// Loads the batch file at `path` (`.jsonl` or `.jsonl.gz`) as batch `batch_id`.
    pub async fn load(&self, path: &Path, batch_id: u64) -> Result<LoadReport> {
        self.load_inner(path, batch_id, false).await
    }

    async fn load_inner(
        &self,
        path: &Path,
        batch_id: u64,
        allow_managed: bool,
    ) -> Result<LoadReport> {
        if self.config.heap_mib < MIN_HEAP_MIB {
            return Err(Error::Invalid(format!(
                "heap_mib must be at least {MIN_HEAP_MIB}"
            )));
        }
        let (timestamp, granularity, partition_spec_id, timestamp_metrics) =
            self.index_contracts(allow_managed).await?;
        let plan = Arc::new(self.plan(path, &timestamp).await?);
        if self.config.append_only && plan.is_empty() {
            return Err(Error::Invalid("batch is empty".into()));
        }
        self.hit(Step::Plan).await?;

        let mut uploaded: Vec<Uploaded> = vec![];
        let mut built = false;
        let mut analyzers: Option<AnalyzerConfig> = None;
        for attempt in 1..=self.config.max_attempts {
            let builder = self.base(batch_id, attempt == 1).await?;
            if analyzers.is_none() {
                analyzers = Some(AnalyzerConfig::from_property(
                    builder
                        .table()
                        .metadata()
                        .properties()
                        .get(ANALYZER_PROPERTY)
                        .map(String::as_str),
                )?);
            }
            if attempt == 1 {
                self.hit(Step::Head).await?;
            }
            let deletes = if self.config.append_only {
                BTreeMap::new()
            } else {
                resolve(&builder, &self.index, self.config.resolve_cache_mib, &plan).await?
            };
            if attempt == 1 {
                self.hit(Step::Resolve).await?;
            }
            if !built {
                if plan.ids(OpKind::Upsert).next().is_some() {
                    let analyzer_config = analyzers.as_ref().expect("set above").clone();
                    if granularity == PartitionGranularity::None {
                        let seg = self
                            .build_unpartitioned(path, &plan, &analyzer_config, &timestamp)
                            .await?;
                        self.hit(Step::Build).await?;
                        uploaded.push(
                            self.upload(seg, partition_spec_id, false, None, timestamp_metrics)
                                .await?,
                        );
                    } else {
                        let spools = self
                            .spool_partitions(path, &plan, &timestamp, granularity)
                            .await?;
                        let mut first_segment = true;
                        for (partition, spool_path) in spools.paths {
                            let config = BuildConfig {
                                heap_mib: self.config.heap_mib,
                                analyzers: analyzer_config.clone(),
                                timestamp: timestamp.clone(),
                            };
                            let seg = tokio::task::spawn_blocking(move || {
                                let file = std::fs::File::open(spool_path)?;
                                let docs = BufReader::new(file).lines().map(|line| {
                                    let line = line?;
                                    let mut record: SpoolRecord = serde_json::from_str(&line)?;
                                    record.doc.timestamp = record.timestamp;
                                    Ok(record.doc)
                                });
                                segment::build_segment(docs, &config)
                            })
                            .await
                            .map_err(join_error)??;
                            if first_segment {
                                self.hit(Step::Build).await?;
                                first_segment = false;
                            }
                            uploaded.push(
                                self.upload(
                                    seg,
                                    partition_spec_id,
                                    true,
                                    partition,
                                    timestamp_metrics,
                                )
                                .await?,
                            );
                        }
                    }
                    self.hit(Step::Upload).await?;
                }
                built = true;
            }

            let replaced = deletes.values().map(RoaringTreemap::len).sum();
            let batch = Batch {
                id: batch_id,
                upserts: plan.ids(OpKind::Upsert).count() as u64,
                deletes: plan.ids(OpKind::Delete).count() as u64,
            };
            let base_location = builder.table().metadata_location().map(String::from);
            let snapshot_id = builder.snapshot_id();
            let files: Vec<_> = uploaded.iter().map(|u| u.file.clone()).collect();
            self.hit(Step::BeforeCommit).await?;
            let result = if self.config.append_only || (deletes.is_empty() && !files.is_empty()) {
                builder.append(files, &batch).await
            } else {
                builder.overwrite(files, deletes, &batch).await
            };
            let result = match result {
                Ok(_) => self.hit(Step::AfterCommit).await,
                Err(e) => Err(e),
            };
            if let Err(e) = result
                && settle(
                    &self.catalog,
                    &self.index,
                    e,
                    base_location.as_deref(),
                    snapshot_id,
                )
                .await?
                .is_none()
            {
                continue;
            }
            return Ok(LoadReport {
                batch_id,
                snapshot_id,
                ops: plan.ops(),
                upserts: batch.upserts,
                deletes: batch.deletes,
                replaced,
                segment: uploaded.first().map(|u| u.url.clone()),
                segments: uploaded.iter().map(|u| u.url.clone()).collect(),
                attempts: attempt,
                analyzer: analyzers.clone().expect("set above"),
            });
        }
        Err(Error::Conflict)
    }

    fn options(&self) -> BatchOptions {
        BatchOptions {
            max_line_bytes: self.config.max_line_bytes,
            index: Some(self.index.name().to_string()),
        }
    }

    /// Reads and validates the index's timestamp-field contract from its metadata.
    async fn index_contracts(
        &self,
        allow_managed: bool,
    ) -> Result<(TimestampConfig, PartitionGranularity, i32, bool)> {
        let (_, table) = self.catalog.head(&self.index).await?;
        self.check_ingest_managed(&table, allow_managed)?;
        let properties = table.metadata().properties();
        let timestamp =
            TimestampConfig::from_property(properties.get(TIMESTAMP_PROPERTY).map(String::as_str))?;
        let spec = table.metadata().default_partition_spec();
        let granularity = granularity_from_spec(spec)?;
        if granularity != PartitionGranularity::None && timestamp.field().is_none() {
            return Err(Error::Invalid(format!(
                "{}: partitioned index has no timestamp-field contract",
                self.index.url()
            )));
        }
        let timestamp_metrics =
            segment::timestamp_metrics_enabled(table.metadata().current_schema(), &timestamp);
        Ok((timestamp, granularity, spec.spec_id(), timestamp_metrics))
    }

    /// Pass 1: validates the whole batch and keeps each id's last op.
    async fn plan(&self, path: &Path, timestamp: &TimestampConfig) -> Result<Plan> {
        let (path, options, timestamp, append_only) = (
            path.to_path_buf(),
            self.options(),
            timestamp.field().map(str::to_string),
            self.config.append_only,
        );
        tokio::task::spawn_blocking(move || {
            let reader =
                BatchReader::open_with(&path, options)?.with_timestamp_field(timestamp.as_deref());
            Plan::build_with_append_only(reader, append_only)
        })
        .await
        .map_err(join_error)?
    }

    /// Reads the head, checks the batch id, and opens a view of that same head: the ids are
    /// resolved against exactly the snapshot the commit is based on.
    async fn base(&self, batch_id: u64, first: bool) -> Result<SnapshotBuilder<'_>> {
        let builder = SnapshotBuilder::new(&self.catalog, &self.index).await?;
        self.check_batch_id(builder.table(), batch_id, first)?;
        Ok(builder)
    }

    /// Refuses direct loads of an index managed by `spock ingest`, unless forced or the caller
    /// is the ingest runner.
    fn check_ingest_managed(&self, table: &Table, allow_managed: bool) -> Result<()> {
        let managed = table
            .metadata()
            .properties()
            .get(INGEST_MANAGED)
            .map(String::as_str)
            == Some("true");
        if managed && !allow_managed && !self.config.force {
            return Err(Error::Invalid(format!(
                "{}: index is managed by `spock ingest`; write through `spock ingest` \
                 or pass `--force` to `spock load`",
                self.index.url()
            )));
        }
        Ok(())
    }

    /// Refuses a batch id that is not greater than the head's, unless forced: `Invalid` the
    /// first time, `LostRace` after a conflict.
    fn check_batch_id(&self, table: &Table, batch_id: u64, first: bool) -> Result<()> {
        let Some(last) = last_batch_id(table)? else {
            return Ok(());
        };
        if batch_id > last || self.config.force {
            Ok(())
        } else if first {
            Err(Error::Invalid(format!(
                "batch id {batch_id} is not greater than the last batch id {last}; \
                 use force to load it anyway"
            )))
        } else {
            Err(Error::LostRace { batch_id, last })
        }
    }

    /// Legacy pass 2: build one segment directly from the batch.
    async fn build_unpartitioned(
        &self,
        path: &Path,
        plan: &Arc<Plan>,
        analyzers: &AnalyzerConfig,
        timestamp: &TimestampConfig,
    ) -> Result<segment::BuiltSegment> {
        let (path, options, plan) = (path.to_path_buf(), self.options(), plan.clone());
        let config = BuildConfig {
            heap_mib: self.config.heap_mib,
            analyzers: analyzers.clone(),
            timestamp: timestamp.clone(),
        };
        let timestamp = timestamp.field().map(str::to_string);
        tokio::task::spawn_blocking(move || {
            let reader =
                BatchReader::open_with(&path, options)?.with_timestamp_field(timestamp.as_deref());
            let docs = reader.filter_map(move |entry| match entry {
                Ok(Entry {
                    line,
                    op: Op::Upsert(doc),
                }) => plan.is_last(&doc.id, line).then_some(Ok::<Doc, Error>(doc)),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            });
            segment::build_segment(docs, &config)
        })
        .await
        .map_err(join_error)?
    }

    /// Partition pass writes bounded temporary spools; caller builds each spool sequentially.
    async fn spool_partitions(
        &self,
        path: &Path,
        plan: &Arc<Plan>,
        timestamp: &TimestampConfig,
        granularity: PartitionGranularity,
    ) -> Result<PartitionSpools> {
        let (path, options, plan) = (path.to_path_buf(), self.options(), plan.clone());
        let timestamp = timestamp.field().map(str::to_string);
        tokio::task::spawn_blocking(move || {
            let reader =
                BatchReader::open_with(&path, options)?.with_timestamp_field(timestamp.as_deref());
            let spool = tempfile::TempDir::new()?;
            let mut paths: BTreeMap<Option<i32>, PathBuf> = BTreeMap::new();
            for entry in reader {
                let Entry { line, op } = entry?;
                let Op::Upsert(doc) = op else { continue };
                if !plan.is_last(&doc.id, line) {
                    continue;
                }
                let partition = if let Some(ms) = doc.timestamp {
                    let value = match granularity {
                        PartitionGranularity::Hour => ms.div_euclid(3_600_000),
                        PartitionGranularity::Day => ms.div_euclid(86_400_000),
                        PartitionGranularity::None => unreachable!(),
                    };
                    Some(i32::try_from(value).map_err(|_| {
                        Error::Invalid(format!(
                            "timestamp {ms} is outside the Iceberg partition range"
                        ))
                    })?)
                } else {
                    None
                };
                if !paths.contains_key(&partition) {
                    let path = spool.path().join(format!("{}.jsonl", paths.len()));
                    paths.insert(partition, path);
                }
                let path = paths.get(&partition).expect("inserted above");
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?;
                let value = serde_json::json!({"doc":&doc, "timestamp":doc.timestamp});
                serde_json::to_writer(&mut file, &value)?;
                file.write_all(b"\n")?;
            }
            Ok(PartitionSpools {
                _dir: spool,
                paths: paths.into_iter().collect(),
            })
        })
        .await
        .map_err(join_error)?
    }

    async fn upload(
        &self,
        built: segment::BuiltSegment,
        partition_spec_id: i32,
        partitioned: bool,
        partition: Option<i32>,
        timestamp_metrics: bool,
    ) -> Result<Uploaded> {
        let store = self.index.store();
        let key = format!(
            "{}data/{}.seg.puffin",
            self.index.prefix(),
            uuid::Uuid::new_v4()
        );
        let file = segment::write_segment(store, &key, &built).await?;
        let timestamp_bounds = built.timestamp_bounds;
        tokio::task::spawn_blocking(move || drop(built))
            .await
            .map_err(join_error)?;
        let url = store.url_of(&key);
        Ok(Uploaded {
            file: file.data_file_with_partition_value_and_bounds(
                &url,
                partition_spec_id,
                partitioned,
                partition,
                timestamp_bounds.filter(|_| timestamp_metrics),
            )?,
            url,
        })
    }

    /// Acts on the failpoint if it is set for `step` and has not fired.
    async fn hit(&self, step: Step) -> Result<()> {
        match &self.config.failpoint {
            Some(fp) => fp.hit(step).await,
            None => Ok(()),
        }
    }
}

fn granularity_from_spec(spec: &iceberg::spec::PartitionSpec) -> Result<PartitionGranularity> {
    match spec.fields() {
        [] => Ok(PartitionGranularity::None),
        [field] if field.source_id == 5 => match field.transform {
            Transform::Hour => Ok(PartitionGranularity::Hour),
            Transform::Day => Ok(PartitionGranularity::Day),
            _ => Err(Error::Invalid(
                "unsupported Iceberg partition transform".into(),
            )),
        },
        _ => Err(Error::Invalid("unsupported Iceberg partition spec".into())),
    }
}

/// The live docs in the builder's base snapshot that the plan replaces or deletes.
async fn resolve(
    builder: &SnapshotBuilder<'_>,
    index: &IndexRef,
    cache_mib: usize,
    plan: &Plan,
) -> Result<BTreeMap<String, RoaringTreemap>> {
    let mut ids: Vec<&str> = plan
        .ids(OpKind::Upsert)
        .chain(plan.ids(OpKind::Delete))
        .collect();
    ids.sort_unstable();
    let properties = builder.table().metadata().properties();
    match properties.get(FORMAT_PROPERTY) {
        None => {}
        Some(v) if v == FORMAT_VERSION => {}
        Some(v) => {
            return Err(Error::Unsupported(format!(
                "{}: {FORMAT_PROPERTY} is {v:?}, this reader supports {FORMAT_VERSION:?}",
                index.url()
            )));
        }
    }
    let analyzers =
        AnalyzerConfig::from_property(properties.get(ANALYZER_PROPERTY).map(String::as_str))
            .map_err(|e| match e {
                Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
                other => other,
            })?;
    let timestamp =
        TimestampConfig::from_property(properties.get(TIMESTAMP_PROPERTY).map(String::as_str))
            .map_err(|e| match e {
                Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
                other => other,
            })?;
    let _synonyms =
        SynonymConfig::from_property(properties.get(SYNONYMS_PROPERTY).map(String::as_str))
            .and_then(|synonyms| {
                synonyms.validate_against(&analyzers)?;
                Ok(synonyms)
            })
            .map_err(|e| match e {
                Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
                other => other,
            })?;
    let live = match builder.table().metadata().current_snapshot() {
        Some(snapshot) => {
            let counters = index.store().counters();
            live_segments_at_counted(builder.table(), snapshot, Some(counters)).await?
        }
        None => vec![],
    };
    let cache = crate::cache::CacheConfig::memory(cache_mib << 20)
        .open()
        .await?;
    crate::index::resolve::resolve_live_segments(
        index.store(),
        &live,
        &cache,
        &analyzers,
        &timestamp,
        &ids,
    )
    .await
}

/// Copies `input` to a temp file named `.jsonl`, or `.jsonl.gz` if it starts with the gzip magic.
fn copy_to_temp<R: Read>(input: R, dir: Option<&Path>) -> Result<tempfile::NamedTempFile> {
    let mut input = BufReader::new(input);
    let gzip = input.fill_buf()?.starts_with(&[0x1f, 0x8b]);
    let mut builder = tempfile::Builder::new();
    builder
        .prefix("spock-batch-")
        .suffix(if gzip { ".jsonl.gz" } else { ".jsonl" });
    let mut file = match dir {
        Some(dir) => builder.tempfile_in(dir)?,
        None => builder.tempfile()?,
    };
    std::io::copy(&mut input, &mut file)?;
    Ok(file)
}

fn join_error(e: tokio::task::JoinError) -> Error {
    Error::Io(std::io::Error::other(e))
}
