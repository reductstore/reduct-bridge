// Copyright 2026 ReductSoftware UG
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
use crate::message::Attachment;
#[cfg(any(feature = "ros1", feature = "ros2"))]
use crate::message::LEGACY_ROS_ATTACHMENT_KEY;
#[cfg(any(feature = "ros1", feature = "ros2"))]
use crate::message::SCHEMA_ATTACHMENT_KEY;
use crate::message::{Message, Record};
use crate::remote::RemoteInstanceLauncher;
use crate::runtime::ComponentRuntime;
use anyhow::{Error, anyhow, bail};
use bytesize::ByteSize;
use log::{debug, info, warn};
use mcap::{
    Compression, WriteOptions, Writer,
    records::{MessageHeader, Metadata},
};
use reduct_rs::{
    Bucket, ErrorCode, QuotaType, RecordBuilder, ReductClient, WriteRecordBatchBuilder,
};
use serde::Deserialize;
#[cfg(any(feature = "ros1", feature = "ros2"))]
use serde_json::Value;
#[cfg(any(feature = "ros1", feature = "ros2"))]
use std::collections::HashSet;
use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use tokio::sync::mpsc::channel;
use tokio::time::{Duration, MissedTickBehavior, interval};

const CHANNEL_SIZE: usize = 1024;
const DEFAULT_BATCH_MAX_RECORDS: usize = 80;
const DEFAULT_BATCH_MAX_SIZE_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_BATCH_MAX_INTERVAL_MS: u64 = 1000;
const DEFAULT_ATTACHMENTS_RESEND_INTERVAL_MS: u64 = 300_000;

#[derive(Debug, Clone, Deserialize)]
pub struct RemoteConfig {
    pub url: String,
    pub token_api: String,
    pub bucket: String,
    pub prefix: String,
    #[serde(default = "default_batch_max_records")]
    pub batch_max_records: usize,
    #[serde(default = "default_batch_max_size_bytes")]
    pub batch_max_size_bytes: usize,
    #[serde(default = "default_batch_max_interval_ms")]
    pub batch_max_interval_ms: u64,
    #[serde(default = "default_attachments_resend_interval_ms")]
    pub attachments_resend_interval_ms: u64,
    #[serde(default)]
    pub mcap: McapConfig,

    #[serde(default)]
    pub create_bucket: Option<CreateBucketConfig>,
}

#[derive(Debug, Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum McapCompression {
    Zstd,
    Lz4,
}

impl McapCompression {
    fn into_mcap(self) -> Compression {
        match self {
            Self::Zstd => Compression::Zstd,
            Self::Lz4 => Compression::Lz4,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McapConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub compression: Option<McapCompression>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateBucketConfig {
    #[serde(default = "default_quota_type")]
    pub quota_type: QuotaType,
    #[serde(default)]
    pub quota_size: Option<ByteSize>,
}

pub struct ReductInstance {
    cfg: RemoteConfig,
}

fn default_batch_max_records() -> usize {
    DEFAULT_BATCH_MAX_RECORDS
}

fn default_batch_max_interval_ms() -> u64 {
    DEFAULT_BATCH_MAX_INTERVAL_MS
}

fn default_batch_max_size_bytes() -> usize {
    DEFAULT_BATCH_MAX_SIZE_BYTES
}

fn default_attachments_resend_interval_ms() -> u64 {
    DEFAULT_ATTACHMENTS_RESEND_INTERVAL_MS
}

fn default_quota_type() -> QuotaType {
    QuotaType::NONE
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct McapSchema {
    topic: String,
    name: String,
    schema_encoding: &'static str,
    message_encoding: &'static str,
    content_type: &'static str,
    data: Vec<u8>,
}

impl McapSchema {
    fn matches_content_type(&self, content_type: Option<&str>) -> bool {
        content_type == Some(self.content_type)
    }

    #[cfg(any(feature = "ros1", feature = "ros2"))]
    fn from_attachment(attachment: &Attachment) -> Option<Self> {
        if attachment.key != SCHEMA_ATTACHMENT_KEY {
            return None;
        }

        let (schema_encoding, message_encoding, content_type) =
            match attachment.payload.get("encoding").and_then(Value::as_str) {
                Some("ros1") => ("ros1msg", "ros1", "application/ros1"),
                Some("cdr") => ("ros2msg", "cdr", "application/cdr"),
                _ => return None,
            };
        let topic = attachment
            .payload
            .get("topic")
            .and_then(Value::as_str)?
            .to_string();
        let name = attachment
            .payload
            .get("schema_name")
            .and_then(Value::as_str)?
            .to_string();
        let data = attachment
            .payload
            .get("schema")
            .and_then(Value::as_str)?
            .as_bytes()
            .to_vec();
        if topic.is_empty() || name.is_empty() || data.is_empty() {
            return None;
        }

        Some(Self {
            topic,
            name,
            schema_encoding,
            message_encoding,
            content_type,
            data,
        })
    }
}

struct McapBatch {
    entry_name: String,
    writer: Writer<Cursor<Vec<u8>>>,
    channel_id: u16,
    timestamp_us: Option<u64>,
    record_count: usize,
    payload_size: usize,
    sequence: u32,
    labels: BTreeMap<u32, BTreeMap<String, String>>,
}

impl McapBatch {
    fn new(
        entry_name: impl Into<String>,
        schema: &McapSchema,
        compression: Option<McapCompression>,
    ) -> Result<Self, Error> {
        let mut writer = WriteOptions::new()
            .compression(compression.map(McapCompression::into_mcap))
            .create(Cursor::new(Vec::new()))?;
        let schema_id = writer.add_schema(&schema.name, schema.schema_encoding, &schema.data)?;
        let channel_id = writer.add_channel(
            schema_id,
            &schema.topic,
            schema.message_encoding,
            &BTreeMap::new(),
        )?;

        Ok(Self {
            entry_name: entry_name.into(),
            writer,
            channel_id,
            timestamp_us: None,
            record_count: 0,
            payload_size: 0,
            sequence: 0,
            labels: BTreeMap::new(),
        })
    }

    fn append(&mut self, record: &Record) -> Result<(), Error> {
        let timestamp_ns = record
            .timestamp_us
            .checked_mul(1_000)
            .ok_or_else(|| anyhow!("MCAP timestamp exceeds nanosecond precision range"))?;
        self.writer.write_to_known_channel(
            &MessageHeader {
                channel_id: self.channel_id,
                sequence: self.sequence,
                log_time: timestamp_ns,
                publish_time: timestamp_ns,
            },
            &record.content,
        )?;
        if !record.labels.is_empty() {
            self.labels.insert(
                self.sequence,
                record
                    .labels
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            );
        }
        self.timestamp_us.get_or_insert(record.timestamp_us);
        self.record_count += 1;
        self.payload_size = self.payload_size.saturating_add(record.content.len());
        self.sequence = self.sequence.wrapping_add(1);
        Ok(())
    }

    fn should_flush(&self, cfg: &RemoteConfig) -> bool {
        self.record_count >= cfg.batch_max_records || self.payload_size >= cfg.batch_max_size_bytes
    }

    fn finish(mut self) -> Result<Record, Error> {
        if !self.labels.is_empty() {
            let mut metadata = BTreeMap::new();
            metadata.insert("format".to_string(), "application/json".to_string());
            metadata.insert(
                "index".to_string(),
                serde_json::to_string(&self.labels)
                    .map_err(|err| anyhow!("Failed to encode MCAP record labels: {err}"))?,
            );
            self.writer.write_metadata(&Metadata {
                name: "reduct.record_labels".to_string(),
                metadata,
            })?;
        }
        self.writer.finish()?;
        Ok(Record {
            timestamp_us: self
                .timestamp_us
                .ok_or_else(|| anyhow!("Cannot finish an empty MCAP batch"))?,
            entry_name: self.entry_name,
            content: self.writer.into_inner().into_inner().into(),
            content_type: Some("application/x-mcap".to_string()),
            labels: HashMap::new(),
        })
    }
}

impl ReductInstance {
    pub fn new(cfg: RemoteConfig) -> Self {
        Self { cfg }
    }

    async fn resolve_bucket(client: &ReductClient, cfg: &RemoteConfig) -> Result<Bucket, Error> {
        match client.get_bucket(&cfg.bucket).await {
            Ok(bucket) => Ok(bucket),

            Err(err) if err.status() == ErrorCode::NotFound => {
                let Some(create_bucket) = &cfg.create_bucket else {
                    bail!(
                        "Failed to access bucket '{}': bucket does not exist. Configure [remotes.reduct.<name>.create_bucket] to create it automatically.",
                        cfg.bucket
                    );
                };

                info!(
                    "Bucket '{}' does not exist, creating it with quota type {:?}{}",
                    cfg.bucket,
                    create_bucket.quota_type,
                    create_bucket
                        .quota_size
                        .map(|size| format!(" and quota size {} bytes", size))
                        .unwrap_or_default()
                );

                let mut request = client
                    .create_bucket(&cfg.bucket)
                    .quota_type(create_bucket.quota_type.clone());

                if let Some(quota_size) = create_bucket.quota_size {
                    request = request.quota_size(quota_size.as_u64());
                }

                request
                    .exist_ok(true)
                    .send()
                    .await
                    .map_err(|err| anyhow!("Failed to create bucket '{}': {}", cfg.bucket, err))
            }

            Err(err) => Err(anyhow!("Failed to access bucket '{}': {}", cfg.bucket, err)),
        }
    }

    fn normalize_entry_path(prefix: &str, entry_name: &str) -> Option<String> {
        let entry = prefix
            .split('/')
            .chain(entry_name.split('/'))
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>()
            .join("/");

        if entry.is_empty() { None } else { Some(entry) }
    }
    fn batch_reached_limits(cfg: &RemoteConfig, record_count: usize, size: usize) -> bool {
        record_count >= cfg.batch_max_records || size >= cfg.batch_max_size_bytes
    }

    fn to_reduct_record(cfg: &RemoteConfig, record: Record) -> Option<reduct_rs::Record> {
        let entry = match Self::normalize_entry_path(&cfg.prefix, &record.entry_name) {
            Some(entry) => entry,
            None => {
                warn!(
                    "Skipping record with invalid entry path prefix='{}' entry_name='{}'",
                    cfg.prefix, record.entry_name
                );
                return None;
            }
        };

        let mut builder = RecordBuilder::new()
            .entry(entry)
            .timestamp_us(record.timestamp_us)
            .labels(record.labels)
            .data(record.content);

        if let Some(content_type) = record.content_type {
            builder = builder.content_type(content_type);
        }

        Some(builder.build())
    }

    async fn flush_batch(bucket: &Bucket, batch: &mut WriteRecordBatchBuilder) {
        let record_count = batch.record_count();
        let batch_size = batch.size();
        if record_count == 0 {
            return;
        }

        let batch_to_send = std::mem::replace(batch, bucket.write_record_batch());

        match batch_to_send.send().await {
            Ok(failed_records) => {
                if failed_records.is_empty() {
                    debug!(
                        "Wrote {} record(s) to ReductStore ({} bytes)",
                        record_count, batch_size
                    );
                } else {
                    for ((entry, ts), err) in failed_records {
                        warn!("Failed writing record to '{}' at {}: {}", entry, ts, err);
                    }
                }
            }
            Err(err) => {
                warn!(
                    "Failed to send Reduct batch with {} record(s), {} bytes: {}",
                    record_count, batch_size, err
                );
            }
        }
    }

    fn append_mcap_batch(
        cfg: &RemoteConfig,
        batch: &mut WriteRecordBatchBuilder,
        mcap_batch: McapBatch,
    ) {
        match mcap_batch.finish() {
            Ok(record) => {
                if let Some(record) = Self::to_reduct_record(cfg, record) {
                    batch.append_record(record);
                }
            }
            Err(err) => warn!("Failed to finish MCAP batch: {}", err),
        }
    }

    async fn flush_mcap_batches(
        cfg: &RemoteConfig,
        bucket: &Bucket,
        batch: &mut WriteRecordBatchBuilder,
        mcap_batches: &mut HashMap<String, McapBatch>,
    ) {
        for (_, mcap_batch) in std::mem::take(mcap_batches) {
            Self::append_mcap_batch(cfg, batch, mcap_batch);
            if Self::batch_reached_limits(cfg, batch.record_count(), batch.size()) {
                Self::flush_batch(bucket, batch).await;
            }
        }
        Self::flush_batch(bucket, batch).await;
    }

    #[cfg(any(feature = "ros1", feature = "ros2"))]
    async fn resolve_attachment_key(
        cfg: &RemoteConfig,
        bucket: &Bucket,
        mut attachment: Attachment,
    ) -> Attachment {
        if attachment.key == SCHEMA_ATTACHMENT_KEY {
            if let Some(entry) = Self::normalize_entry_path(&cfg.prefix, &attachment.entry_name) {
                if matches!(
                    bucket.read_attachments(&entry).await,
                    Ok(existing) if existing.contains_key(LEGACY_ROS_ATTACHMENT_KEY)
                ) {
                    attachment.key = LEGACY_ROS_ATTACHMENT_KEY.to_string();
                }
            }
        }
        attachment
    }

    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    async fn write_attachment(cfg: &RemoteConfig, bucket: &Bucket, attachment: &Attachment) {
        let Some(entry) = Self::normalize_entry_path(&cfg.prefix, &attachment.entry_name) else {
            warn!(
                "Skipping attachment with invalid entry path prefix='{}' entry_name='{}'",
                cfg.prefix, attachment.entry_name
            );
            return;
        };

        let mut attachments = std::collections::HashMap::new();
        attachments.insert(attachment.key.clone(), attachment.payload.clone());
        if let Err(err) = bucket.write_attachments(&entry, attachments).await {
            warn!("Failed to write attachment for entry '{}': {}", entry, err);
        }
    }

    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    fn update_attachment_cache(
        cfg: &RemoteConfig,
        cache: &mut std::collections::HashMap<
            String,
            std::collections::HashMap<String, serde_json::Value>,
        >,
        attachment: &Attachment,
    ) {
        let Some(entry) = Self::normalize_entry_path(&cfg.prefix, &attachment.entry_name) else {
            return;
        };

        cache
            .entry(entry)
            .or_default()
            .insert(attachment.key.clone(), attachment.payload.clone());
    }

    async fn resend_attachments(
        bucket: &Bucket,
        cache: &std::collections::HashMap<
            String,
            std::collections::HashMap<String, serde_json::Value>,
        >,
    ) {
        for (entry, cached_attachments) in cache {
            if cached_attachments.is_empty() {
                continue;
            }

            if let Err(err) = bucket
                .write_attachments(entry, cached_attachments.clone())
                .await
            {
                warn!(
                    "Failed to resend attachments for entry '{}': {}",
                    entry, err
                );
            }
        }
    }
}

#[async_trait::async_trait]
impl RemoteInstanceLauncher for ReductInstance {
    async fn launch(&self) -> Result<ComponentRuntime, Error> {
        let cfg = self.cfg.clone();
        if cfg.batch_max_records == 0 {
            bail!("Reduct remote batch_max_records must be greater than 0");
        }
        if cfg.batch_max_size_bytes == 0 {
            bail!("Reduct remote batch_max_size_bytes must be greater than 0");
        }
        if cfg.batch_max_interval_ms == 0 {
            bail!("Reduct remote batch_max_interval_ms must be greater than 0");
        }
        if let Some(create_bucket) = &cfg.create_bucket {
            if matches!(create_bucket.quota_type, QuotaType::FIFO | QuotaType::HARD)
                && create_bucket.quota_size.is_none()
            {
                bail!(
                    "Reduct remote create_bucket.quota_size is required when create_bucket.quota_type is FIFO or HARD"
                );
            }
            if let Some(quota_size) = create_bucket.quota_size {
                if quota_size.as_u64() == 0 {
                    bail!("Reduct remote create_bucket.quota_size must be greater than 0");
                }
            }
        }

        let client = ReductClient::builder()
            .url(&cfg.url)
            .api_token(&cfg.token_api)
            .try_build()
            .map_err(|err| anyhow!("Failed to build Reduct client for '{}': {}", cfg.url, err))?;
        let (tx, mut rx) = channel::<Message>(CHANNEL_SIZE);
        let bucket: Bucket = Self::resolve_bucket(&client, &cfg).await?;
        info!(
            "Launching Reduct remote '{}' bucket '{}' prefix '{}' batch >{} records, >{} bytes, every {}ms; attachments resend interval {}ms (0 disables)",
            cfg.url,
            cfg.bucket,
            cfg.prefix,
            cfg.batch_max_records,
            cfg.batch_max_size_bytes,
            cfg.batch_max_interval_ms,
            cfg.attachments_resend_interval_ms,
        );

        let task = tokio::spawn(async move {
            debug!("Reduct worker task started for {}", cfg.url);
            let mut batch = bucket.write_record_batch();
            let mut mcap_batches = HashMap::<String, McapBatch>::new();
            #[cfg(any(feature = "ros1", feature = "ros2"))]
            let mut mcap_schemas = HashMap::<String, McapSchema>::new();
            #[cfg(any(feature = "ros1", feature = "ros2"))]
            let mut mcap_fallback_entries = HashSet::<String>::new();

            #[cfg(not(any(feature = "ros1", feature = "ros2")))]
            let mcap_schemas = HashMap::<String, McapSchema>::new();
            let mut flush_ticker = interval(Duration::from_millis(cfg.batch_max_interval_ms));
            flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
            let mut attachment_cache = std::collections::HashMap::<
                String,
                std::collections::HashMap<String, serde_json::Value>,
            >::new();
            #[cfg(not(any(feature = "ros1", feature = "ros2", feature = "mqtt")))]
            let attachment_cache = std::collections::HashMap::<
                String,
                std::collections::HashMap<String, serde_json::Value>,
            >::new();
            let mut attachments_resend_ticker = if cfg.attachments_resend_interval_ms > 0 {
                let mut ticker =
                    interval(Duration::from_millis(cfg.attachments_resend_interval_ms));
                ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
                Some(ticker)
            } else {
                None
            };

            loop {
                tokio::select! {
                    maybe_message = rx.recv() => {
                        match maybe_message {
                            Some(Message::Data(record)) => {
                                let mcap_schema = if cfg.mcap.enabled {
                                    mcap_schemas.get(&record.entry_name).filter(|schema| {
                                        schema.matches_content_type(record.content_type.as_deref())
                                    })
                                } else {
                                    None
                                };
                                if let Some(schema) = mcap_schema {
                                    let append_result = if let Some(mcap_batch) =
                                        mcap_batches.get_mut(&record.entry_name)
                                    {
                                        mcap_batch.append(&record)
                                    } else {
                                        let entry_name = record.entry_name.clone();
                                        match McapBatch::new(
                                            entry_name.clone(),
                                            schema,
                                            cfg.mcap.compression,
                                        ) {
                                            Ok(mut mcap_batch) => {
                                                let result = mcap_batch.append(&record);
                                                mcap_batches.insert(entry_name, mcap_batch);
                                                result
                                            }
                                            Err(err) => {
                                                Err(anyhow!("Failed to create MCAP batch: {err}"))
                                            }
                                        }
                                    };

                                    match append_result {
                                        Ok(()) => {
                                            let should_flush = mcap_batches
                                                .get(&record.entry_name)
                                                .is_some_and(|mcap_batch| {
                                                    mcap_batch.should_flush(&cfg)
                                                });
                                            if should_flush {
                                                if let Some(mcap_batch) =
                                                    mcap_batches.remove(&record.entry_name)
                                                {
                                                    Self::append_mcap_batch(
                                                        &cfg,
                                                        &mut batch,
                                                        mcap_batch,
                                                    );
                                                    Self::flush_batch(&bucket, &mut batch).await;
                                                }
                                            }
                                        }
                                        Err(err) => {
                                            if let Some(mcap_batch) =
                                                mcap_batches.remove(&record.entry_name)
                                            {
                                                Self::append_mcap_batch(
                                                    &cfg,
                                                    &mut batch,
                                                    mcap_batch,
                                                );
                                            }
                                            #[cfg(any(feature = "ros1", feature = "ros2"))]
                                            if cfg.mcap.enabled {
                                                mcap_fallback_entries.insert(record.entry_name.clone());
                                            }
                                            warn!(
                                                "Failed to encode ROS record for MCAP batch in entry '{}': {}; writing it as a regular record",
                                                record.entry_name, err
                                            );
                                            if let Some(record) =
                                                Self::to_reduct_record(&cfg, record)
                                            {
                                                batch.append_record(record);
                                            }
                                        }
                                    }
                                } else {
                                    #[cfg(any(feature = "ros1", feature = "ros2"))]
                                    let fallback_entry_name = record.entry_name.clone();
                                    if let Some(record) = Self::to_reduct_record(&cfg, record) {
                                        #[cfg(any(feature = "ros1", feature = "ros2"))]
                                        if cfg.mcap.enabled {
                                            mcap_fallback_entries.insert(fallback_entry_name);
                                        }
                                        batch.append_record(record);
                                        if Self::batch_reached_limits(
                                            &cfg,
                                            batch.record_count(),
                                            batch.size(),
                                        ) {
                                            Self::flush_batch(&bucket, &mut batch).await;
                                        }
                                    }
                                }
                            }
                            #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
                            Some(Message::Attachment(attachment)) => {
                                #[cfg(any(feature = "ros1", feature = "ros2"))]
                                if cfg.mcap.enabled {
                                    if let Some(schema) = McapSchema::from_attachment(&attachment) {
                                        let entry_name = attachment.entry_name.clone();
                                        if mcap_schemas.get(&entry_name) != Some(&schema) {
                                            if let Some(mcap_batch) = mcap_batches.remove(&entry_name) {
                                                Self::append_mcap_batch(&cfg, &mut batch, mcap_batch);
                                                Self::flush_batch(&bucket, &mut batch).await;
                                            }
                                            mcap_schemas.insert(entry_name.clone(), schema);
                                        }
                                        if mcap_fallback_entries.contains(&entry_name) {
                                            let attachment =
                                                Self::resolve_attachment_key(&cfg, &bucket, attachment).await;
                                            Self::write_attachment(&cfg, &bucket, &attachment).await;
                                            Self::update_attachment_cache(
                                                &cfg,
                                                &mut attachment_cache,
                                                &attachment,
                                            );
                                        }
                                        continue;
                                    }
                                }
                                #[cfg(any(feature = "ros1", feature = "ros2"))]
                                let attachment = Self::resolve_attachment_key(&cfg, &bucket, attachment).await;
                                Self::write_attachment(&cfg, &bucket, &attachment).await;
                                Self::update_attachment_cache(&cfg, &mut attachment_cache, &attachment);
                            }
                            Some(Message::Stop) => {
                                info!("Stop message received, flushing Reduct batch before shutdown");
                                Self::flush_mcap_batches(&cfg, &bucket, &mut batch, &mut mcap_batches).await;
                                break;
                            }
                            None => {
                                info!("Remote input channel closed, flushing Reduct batch before shutdown");
                                Self::flush_mcap_batches(&cfg, &bucket, &mut batch, &mut mcap_batches).await;
                                break;
                            }
                        }
                    }
                    _ = async {
                        match attachments_resend_ticker.as_mut() {
                            Some(ticker) => {
                                ticker.tick().await;
                            }
                            None => std::future::pending::<()>().await,
                        }
                    } => {
                        Self::resend_attachments(&bucket, &attachment_cache).await;
                    }
                    _ = flush_ticker.tick() => {
                        Self::flush_mcap_batches(&cfg, &bucket, &mut batch, &mut mcap_batches).await;
                    }
                }
            }
        });

        Ok(ComponentRuntime { tx, task })
    }
}

#[cfg(test)]
mod config_tests {
    use super::{McapCompression, RemoteConfig};
    use crate::cfg::{find_named_entry, parse_entry};
    use bytesize::ByteSize;
    use reduct_rs::QuotaType;
    use rstest::rstest;
    use toml::Value;

    fn parse_reduct_remote_config(config_text: &str) -> anyhow::Result<RemoteConfig> {
        let config: Value = toml::from_str(config_text).expect("parse toml");
        let (remote_type, remote_table) =
            find_named_entry(&config, "remotes", "local").expect("find remote");
        assert_eq!(remote_type, "reduct");
        parse_entry(remote_table)
    }

    fn build_remote_config(create_bucket: &str) -> String {
        format!(
            r#"
[remotes.reduct.local]
url = "http://localhost:8383"
token_api = ""
bucket = "my-bucket"
prefix = ""
{create_bucket}
"#
        )
    }

    fn build_legacy_remote_config(create_bucket: &str) -> String {
        format!(
            r#"
[[remotes.reduct]]
name = "local"
url = "http://localhost:8383"
token_api = ""
bucket = "my-bucket"
prefix = ""
{create_bucket}
"#
        )
    }

    #[rstest]
    #[case("1073741824", ByteSize(1073741824))]
    #[case("\"1GB\"", ByteSize(1_000_000_000))]
    #[case("\"4GiB\"", ByteSize(4 * 1024 * 1024 * 1024))]
    fn parses_create_bucket_config_from_toml(
        #[case] quota_size: &str,
        #[case] expected_size: ByteSize,
    ) {
        let cfg = parse_reduct_remote_config(&build_remote_config(&format!(
            r#"

[remotes.reduct.local.create_bucket]
quota_type = "FIFO"
quota_size = {quota_size}
"#
        )))
        .expect("parse remote config");

        let create_bucket = cfg.create_bucket.expect("create_bucket config");
        assert_eq!(create_bucket.quota_type, QuotaType::FIFO);
        assert_eq!(create_bucket.quota_size, Some(expected_size));
    }

    #[rstest]
    #[case("\"10XB\"")]
    #[case("\"abc\"")]
    fn rejects_create_bucket_config_with_invalid_size_unit(#[case] quota_size: &str) {
        let err = parse_reduct_remote_config(&build_remote_config(&format!(
            r#"

[remotes.reduct.local.create_bucket]
quota_type = "FIFO"
quota_size = {quota_size}
"#
        )))
        .expect_err("invalid quota_size should fail");

        let message = err.to_string();
        assert!(message.contains("Failed to deserialize section entry"));
    }

    #[test]
    fn defaults_create_bucket_quota_type_to_none_and_makes_size_optional() {
        let cfg = parse_reduct_remote_config(&build_remote_config(
            r#"

[remotes.reduct.local.create_bucket]
"#,
        ))
        .expect("parse remote config");

        let create_bucket = cfg.create_bucket.expect("create_bucket config");
        assert_eq!(create_bucket.quota_type, QuotaType::NONE);
        assert_eq!(create_bucket.quota_size, None);
    }

    #[test]
    fn omits_create_bucket_config_by_default() {
        let cfg =
            parse_reduct_remote_config(&build_remote_config("")).expect("parse remote config");

        assert!(cfg.create_bucket.is_none());
    }

    #[test]
    fn defaults_attachments_resend_interval_to_enabled_5_minutes() {
        let cfg =
            parse_reduct_remote_config(&build_remote_config("")).expect("parse remote config");

        assert_eq!(cfg.attachments_resend_interval_ms, 300_000);
    }

    #[test]
    fn enables_mcap_batching() {
        let cfg = parse_reduct_remote_config(&build_remote_config(
            r#"

[remotes.reduct.local.mcap]
enabled = true
"#,
        ))
        .expect("parse remote config");

        assert!(cfg.mcap.enabled);
    }

    #[test]
    fn parses_mcap_zstd_compression() {
        let cfg = parse_reduct_remote_config(&build_remote_config(
            r#"

[remotes.reduct.local.mcap]
enabled = true
compression = "zstd"
"#,
        ))
        .expect("parse remote config");

        assert_eq!(cfg.mcap.compression, Some(McapCompression::Zstd));
    }

    #[test]
    fn parses_zero_attachments_resend_interval_as_disabled() {
        let cfg =
            parse_reduct_remote_config(&build_remote_config("attachments_resend_interval_ms = 0"))
                .expect("parse remote config");

        assert_eq!(cfg.attachments_resend_interval_ms, 0);
    }

    #[test]
    fn keeps_legacy_array_of_tables_format_compatible() {
        let cfg = parse_reduct_remote_config(&build_legacy_remote_config(""))
            .expect("parse legacy remote config");

        assert_eq!(cfg.bucket, "my-bucket");
    }
}

#[cfg(test)]
mod unit_tests {
    use super::{
        CreateBucketConfig, McapBatch, McapConfig, McapSchema, ReductInstance, RemoteConfig,
    };
    use crate::message::Record;
    use crate::remote::RemoteInstanceLauncher;
    use bytes::Bytes;
    use bytesize::ByteSize;
    use mcap::io::MessageReader;
    use mcap::read::{Summary, metadata};
    use reduct_rs::QuotaType;
    use std::collections::HashMap;
    use std::io::Cursor;

    #[test]
    fn mcap_batch_embeds_ros_schema_and_payloads() {
        let schema = McapSchema {
            topic: "/chatter".to_string(),
            name: "std_msgs/String".to_string(),
            schema_encoding: "ros1msg",
            message_encoding: "ros1",
            content_type: "application/ros1",
            data: b"string data\n".to_vec(),
        };
        assert!(schema.matches_content_type(Some("application/ros1")));
        assert!(!schema.matches_content_type(Some("application/json")));

        let mut batch = McapBatch::new("chatter", &schema, None).expect("create MCAP batch");
        batch
            .append(&Record {
                timestamp_us: 1,
                entry_name: "chatter".to_string(),
                content: Bytes::from_static(b"\x05\0\0\0hello"),
                content_type: Some("application/ros1".to_string()),
                labels: HashMap::from([("frame".to_string(), "base".to_string())]),
            })
            .expect("append first sample");
        batch
            .append(&Record {
                timestamp_us: 2,
                entry_name: "chatter".to_string(),
                content: Bytes::from_static(b"\x05\0\0\0world"),
                content_type: Some("application/ros1".to_string()),
                labels: HashMap::from([("frame".to_string(), "tip".to_string())]),
            })
            .expect("append second sample");

        let record = batch.finish().expect("finish MCAP batch");
        let messages = MessageReader::new(Cursor::new(record.content.clone()))
            .collect::<Result<Vec<_>, _>>()
            .expect("read MCAP messages");

        let schema = messages[0].channel.schema.as_ref().expect("ROS schema");
        assert_eq!(record.content_type.as_deref(), Some("application/x-mcap"));
        assert_eq!(record.timestamp_us, 1);
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].log_time, 1_000);
        assert_eq!(messages[1].log_time, 2_000);
        assert_eq!(messages[0].channel.topic, "/chatter");
        assert_eq!(messages[0].channel.message_encoding, "ros1");
        assert_eq!(schema.name, "std_msgs/String");
        assert_eq!(schema.encoding, "ros1msg");
        assert_eq!(schema.data.as_ref(), b"string data\n");
        assert_eq!(messages[0].data.as_ref(), b"\x05\0\0\0hello");
        assert_eq!(messages[1].data.as_ref(), b"\x05\0\0\0world");
        let summary = Summary::read(&record.content)
            .expect("read MCAP summary")
            .expect("MCAP summary");
        let labels_metadata = summary
            .metadata_indexes
            .iter()
            .map(|index| metadata(&record.content, index).expect("read metadata"))
            .find(|metadata| metadata.name == "reduct.record_labels")
            .expect("record labels metadata");
        assert_eq!(
            labels_metadata.metadata.get("format").map(String::as_str),
            Some("application/json")
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                labels_metadata.metadata.get("index").expect("label index")
            )
            .expect("decode label index"),
            serde_json::json!({
                "0": {"frame": "base"},
                "1": {"frame": "tip"}
            })
        );
    }

    #[test]
    fn normalize_entry_path_collapses_extra_slashes() {
        assert_eq!(
            ReductInstance::normalize_entry_path("ros_data/", "/tf"),
            Some("ros_data/tf".to_string())
        );
        assert_eq!(
            ReductInstance::normalize_entry_path("/root//", "//a//b/"),
            Some("root/a/b".to_string())
        );
        assert_eq!(ReductInstance::normalize_entry_path("/", "//"), None);
    }

    fn base_remote_config(create_bucket: Option<CreateBucketConfig>) -> RemoteConfig {
        RemoteConfig {
            url: "http://127.0.0.1:8383".to_string(),
            token_api: "".to_string(),
            bucket: "bucket".to_string(),
            prefix: "".to_string(),
            batch_max_records: 1,
            batch_max_size_bytes: 1,
            batch_max_interval_ms: 1,
            attachments_resend_interval_ms: 300_000,
            mcap: McapConfig::default(),
            create_bucket,
        }
    }

    #[tokio::test]
    async fn launch_rejects_fifo_without_quota_size() {
        let remote = ReductInstance::new(base_remote_config(Some(CreateBucketConfig {
            quota_type: QuotaType::FIFO,
            quota_size: None,
        })));

        let err = remote
            .launch()
            .await
            .expect_err("FIFO without quota size should fail validation");
        assert!(
            err.to_string().contains("quota_size is required"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn launch_allows_none_without_quota_size() {
        let remote = ReductInstance::new(base_remote_config(Some(CreateBucketConfig {
            quota_type: QuotaType::NONE,
            quota_size: None,
        })));

        if let Err(err) = remote.launch().await {
            assert!(
                !err.to_string().contains("quota_size is required"),
                "unexpected validation error: {err}"
            );
        }
    }

    #[tokio::test]
    async fn launch_rejects_zero_quota_size() {
        let remote = ReductInstance::new(base_remote_config(Some(CreateBucketConfig {
            quota_type: QuotaType::HARD,
            quota_size: Some(ByteSize(0)),
        })));

        let err = remote
            .launch()
            .await
            .expect_err("zero quota size should fail validation");
        assert!(
            err.to_string().contains("must be greater than 0"),
            "unexpected error: {err}"
        );
    }
    #[test]
    fn reduct_batch_limit_check_is_incremental() {
        let mut cfg = base_remote_config(None);
        cfg.batch_max_records = 2;
        cfg.batch_max_size_bytes = 10;
        assert!(ReductInstance::batch_reached_limits(&cfg, 1, 10));
        assert!(ReductInstance::batch_reached_limits(&cfg, 2, 0));
        assert!(!ReductInstance::batch_reached_limits(&cfg, 1, 0));
    }
}

#[cfg(all(test, feature = "ci"))]
mod ci_tests {
    #[cfg(any(feature = "ros1", feature = "ros2"))]
    use super::LEGACY_ROS_ATTACHMENT_KEY;
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    use super::SCHEMA_ATTACHMENT_KEY;
    use super::{CreateBucketConfig, McapCompression, McapConfig, ReductInstance, RemoteConfig};
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    use crate::message::Attachment;
    use crate::message::{Message, Record};
    use crate::remote::RemoteInstanceLauncher;
    use bytes::Bytes;
    use bytesize::ByteSize;
    use futures_util::StreamExt;
    #[cfg(any(feature = "ros1", feature = "ros2"))]
    use mcap::io::MessageReader;
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    use reduct_rs::ErrorCode;
    use reduct_rs::{QuotaType, ReductClient};
    use rstest::{fixture, rstest};
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    use serde_json::json;
    use std::collections::HashMap;
    use std::env;
    #[cfg(any(feature = "ros1", feature = "ros2"))]
    use std::io::Cursor;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tokio::time::sleep;

    fn unique_suffix() -> String {
        format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("time")
                .as_nanos()
        )
    }

    fn reductstore_url() -> String {
        env::var("REDUCTSTORE_URL").unwrap_or_else(|_| "http://127.0.0.1:8383".to_string())
    }

    async fn reductstore_client() -> ReductClient {
        let url = reductstore_url();
        let client = ReductClient::builder().url(&url).api_token("").build();
        let mut alive = false;
        for _ in 0..40 {
            if client.alive().await.is_ok() {
                alive = true;
                break;
            }
            sleep(Duration::from_millis(250)).await;
        }
        assert!(alive, "ReductStore did not become alive at {url}");
        sleep(Duration::from_secs(2)).await;

        client
    }

    fn remote_config(
        url: String,
        bucket: String,
        create_bucket: Option<CreateBucketConfig>,
        attachments_resend_interval_ms: u64,
    ) -> RemoteConfig {
        RemoteConfig {
            url,
            token_api: "".to_string(),
            bucket,
            prefix: "it/".to_string(),
            batch_max_records: 10,
            batch_max_size_bytes: 1024 * 1024,
            batch_max_interval_ms: 50,
            attachments_resend_interval_ms,
            mcap: McapConfig::default(),
            create_bucket,
        }
    }

    async fn write_data_and_stop(remote: ReductInstance, message: Message) {
        let runtime = remote.launch().await.expect("launch remote");
        runtime.tx.send(message).await.expect("send data");
        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");
    }

    async fn assert_data_record(client: &ReductClient, bucket_name: &str) {
        let bucket = client.get_bucket(bucket_name).await.expect("get bucket");
        let mut query = bucket.query("it/entry").send().await.expect("query");
        let rec = query.next().await.expect("record").expect("query result");
        assert_eq!(rec.content_type(), "text/plain");
        assert_eq!(rec.labels().get("l").map(String::as_str), Some("1"));
        assert_eq!(
            rec.bytes().await.expect("record bytes"),
            Bytes::from("hello")
        );
    }

    #[fixture]
    fn data_message() -> Message {
        Message::Data(Record {
            timestamp_us: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64,
            entry_name: "entry".to_string(),
            content: Bytes::from("hello"),
            content_type: Some("text/plain".to_string()),
            labels: HashMap::from([("l".to_string(), "1".to_string())]),
        })
    }

    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    #[fixture]
    fn ros_attachment_message() -> Message {
        Message::Attachment(Attachment {
            entry_name: "entry".to_string(),
            key: SCHEMA_ATTACHMENT_KEY.to_string(),
            payload: json!({
                "encoding": "ros1",
                "schema": "float64 x",
                "topic": "/sensor/pos",
                "schema_name": "geometry_msgs/Point",
            }),
        })
    }

    #[rstest]
    #[tokio::test]
    async fn ci_reductstore_creates_missing_bucket(data_message: Message) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        let remote = ReductInstance::new(remote_config(
            url,
            bucket_name.clone(),
            Some(CreateBucketConfig {
                quota_type: QuotaType::FIFO,
                quota_size: Some(ByteSize(1024 * 1024 * 1024)),
            }),
            300_000,
        ));

        write_data_and_stop(remote, data_message).await;

        assert_data_record(&client, &bucket_name).await;
        let settings = client
            .get_bucket(&bucket_name)
            .await
            .expect("get bucket")
            .settings()
            .await
            .expect("bucket settings");
        assert_eq!(settings.quota_type, Some(QuotaType::FIFO));
        assert_eq!(settings.quota_size, Some(1024 * 1024 * 1024));
    }

    #[rstest]
    #[tokio::test]
    async fn ci_reductstore_existing_bucket_is_not_modified(data_message: Message) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;
        client
            .create_bucket(&bucket_name)
            .quota_type(QuotaType::HARD)
            .quota_size(2 * 1024 * 1024 * 1024)
            .send()
            .await
            .expect("create bucket");

        let remote = ReductInstance::new(remote_config(
            url,
            bucket_name.clone(),
            Some(CreateBucketConfig {
                quota_type: QuotaType::FIFO,
                quota_size: Some(ByteSize(1024 * 1024 * 1024)),
            }),
            300_000,
        ));

        write_data_and_stop(remote, data_message).await;

        assert_data_record(&client, &bucket_name).await;
        let settings = client
            .get_bucket(&bucket_name)
            .await
            .expect("get bucket")
            .settings()
            .await
            .expect("bucket settings");
        assert_eq!(settings.quota_type, Some(QuotaType::HARD));
        assert_eq!(settings.quota_size, Some(2 * 1024 * 1024 * 1024));
    }

    #[tokio::test]
    async fn ci_reductstore_missing_bucket_without_create_config_fails() {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let _client = reductstore_client().await;

        let remote = ReductInstance::new(remote_config(url, bucket_name, None, 300_000));
        let err = remote
            .launch()
            .await
            .expect_err("missing bucket should fail without create config");

        assert!(
            err.to_string().contains("bucket does not exist"),
            "unexpected error: {err}"
        );
    }

    #[rstest]
    #[tokio::test]
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    async fn ci_reductstore_roundtrip_data_and_attachment(
        data_message: Message,
        ros_attachment_message: Message,
    ) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        let remote = ReductInstance::new(remote_config(url, bucket_name.clone(), None, 300_000));

        let runtime = remote.launch().await.expect("launch remote");
        runtime.tx.send(data_message).await.expect("send data");
        runtime
            .tx
            .send(ros_attachment_message)
            .await
            .expect("send attachment");

        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");

        let bucket = client.get_bucket(&bucket_name).await.expect("get bucket");
        let mut query = bucket.query("it/entry").send().await.expect("query");
        let rec = query.next().await.expect("record").expect("query result");
        assert_eq!(rec.content_type(), "text/plain");
        assert_eq!(rec.labels().get("l").map(String::as_str), Some("1"));
        assert_eq!(
            rec.bytes().await.expect("record bytes"),
            Bytes::from("hello")
        );

        let attachments = bucket
            .read_attachments("it/entry")
            .await
            .expect("read attachments");
        let payload = attachments
            .get(SCHEMA_ATTACHMENT_KEY)
            .expect("$schema attachment");
        assert_eq!(payload["encoding"], "ros1");
        assert_eq!(payload["topic"], "/sensor/pos");
        assert_eq!(payload["schema_name"], "geometry_msgs/Point");
    }

    #[rstest]
    #[tokio::test]
    #[cfg(any(feature = "ros1", feature = "ros2"))]
    async fn ci_reductstore_keeps_legacy_ros_attachment_key(ros_attachment_message: Message) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        let bucket = client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        bucket
            .write_attachments(
                "it/entry",
                HashMap::from([(
                    LEGACY_ROS_ATTACHMENT_KEY.to_string(),
                    json!({"encoding": "ros1"}),
                )]),
            )
            .await
            .expect("seed legacy attachment");

        let remote = ReductInstance::new(remote_config(url, bucket_name.clone(), None, 300_000));
        write_data_and_stop(remote, ros_attachment_message).await;

        let attachments = bucket
            .read_attachments("it/entry")
            .await
            .expect("read attachments");
        let payload = attachments
            .get(LEGACY_ROS_ATTACHMENT_KEY)
            .expect("legacy $ros attachment should be updated in place");
        assert_eq!(payload["topic"], "/sensor/pos");
        assert!(
            !attachments.contains_key(SCHEMA_ATTACHMENT_KEY),
            "should not write a $schema attachment when a legacy $ros key exists"
        );
    }

    #[rstest]
    #[tokio::test]
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    async fn ci_reductstore_resends_removed_attachment_when_enabled(
        ros_attachment_message: Message,
    ) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        let remote = ReductInstance::new(remote_config(url, bucket_name.clone(), None, 500));
        let runtime = remote.launch().await.expect("launch remote");
        runtime
            .tx
            .send(ros_attachment_message)
            .await
            .expect("send attachment");

        let bucket = client.get_bucket(&bucket_name).await.expect("get bucket");
        for _ in 0..10 {
            match bucket.read_attachments("it/entry").await {
                Ok(attachments) if attachments.contains_key(SCHEMA_ATTACHMENT_KEY) => break,
                Ok(_) => {}
                Err(err) if err.status() == ErrorCode::NotFound => {}
                Err(err) => panic!("read attachments: {err:?}"),
            }
            sleep(Duration::from_millis(50)).await;
        }

        let mut removed = false;
        for _ in 0..10 {
            match bucket.remove_attachments("it/entry", None).await {
                Ok(()) => match bucket.read_attachments("it/entry").await {
                    Ok(attachments) if !attachments.contains_key(SCHEMA_ATTACHMENT_KEY) => {
                        removed = true;
                        break;
                    }
                    Err(err) if err.status() == ErrorCode::NotFound => {
                        removed = true;
                        break;
                    }
                    Ok(_) => {}
                    Err(err) => panic!("read attachments after remove: {err:?}"),
                },
                Err(err) => {
                    if err.status() != ErrorCode::Unknown {
                        panic!("remove attachments: {err:?}");
                    }
                }
            }
            sleep(Duration::from_millis(50)).await;
        }

        assert!(
            removed,
            "expected $schema attachment to be removed before resend"
        );

        let mut restored = false;
        for _ in 0..30 {
            match bucket.read_attachments("it/entry").await {
                Ok(attachments) if attachments.contains_key(SCHEMA_ATTACHMENT_KEY) => {
                    restored = true;
                    break;
                }
                Ok(_) => {}
                Err(err) if err.status() == ErrorCode::NotFound => {}
                Err(err) => panic!("read attachments: {err:?}"),
            }
            sleep(Duration::from_millis(50)).await;
        }

        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");

        assert!(restored, "expected $schema attachment to be resent");
    }

    #[rstest]
    #[tokio::test]
    #[cfg(any(feature = "ros1", feature = "ros2", feature = "mqtt"))]
    async fn ci_reductstore_does_not_resend_removed_attachment_when_disabled(
        ros_attachment_message: Message,
    ) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        let remote = ReductInstance::new(remote_config(url, bucket_name.clone(), None, 0));
        let runtime = remote.launch().await.expect("launch remote");
        runtime
            .tx
            .send(ros_attachment_message)
            .await
            .expect("send attachment");

        let bucket = client.get_bucket(&bucket_name).await.expect("get bucket");
        for _ in 0..10 {
            match bucket.read_attachments("it/entry").await {
                Ok(attachments) if attachments.contains_key(SCHEMA_ATTACHMENT_KEY) => break,
                Ok(_) => {}
                Err(err) if err.status() == ErrorCode::NotFound => {}
                Err(err) => panic!("read attachments: {err:?}"),
            }
            sleep(Duration::from_millis(50)).await;
        }

        bucket
            .remove_attachments("it/entry", None)
            .await
            .expect("remove attachments");

        sleep(Duration::from_millis(250)).await;

        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");

        match bucket.read_attachments("it/entry").await {
            Ok(attachments) => assert!(!attachments.contains_key(SCHEMA_ATTACHMENT_KEY)),
            Err(err) if err.status() == ErrorCode::NotFound => {}
            Err(err) => panic!("read attachments: {err:?}"),
        }
    }
    #[cfg(any(feature = "ros1", feature = "ros2"))]
    async fn assert_ros_mcap_batch(
        encoding: &str,
        topic: &str,
        schema_name: &str,
        schema_data: &str,
        content_type: &str,
        schema_encoding: &str,
        message_encoding: &str,
        payloads: &[&[u8]],
    ) {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;

        client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        let mut config = remote_config(url, bucket_name.clone(), None, 300_000);
        config.mcap.enabled = true;
        config.mcap.compression = Some(McapCompression::Zstd);
        let remote = ReductInstance::new(config);
        let runtime = remote.launch().await.expect("launch remote");
        runtime
            .tx
            .send(Message::Attachment(Attachment {
                entry_name: "entry".to_string(),
                key: SCHEMA_ATTACHMENT_KEY.to_string(),
                payload: json!({
                    "encoding": encoding,
                    "topic": topic,
                    "schema_name": schema_name,
                    "schema": schema_data,
                }),
            }))
            .await
            .expect("send schema");
        for (index, content) in payloads.iter().enumerate() {
            runtime
                .tx
                .send(Message::Data(Record {
                    timestamp_us: (index as u64 + 1) * 10,
                    entry_name: "entry".to_string(),
                    content: Bytes::copy_from_slice(content),
                    content_type: Some(content_type.to_string()),
                    labels: HashMap::new(),
                }))
                .await
                .expect("send data");
        }
        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");

        let bucket = client.get_bucket(&bucket_name).await.expect("get bucket");
        let mut query = bucket.query("it/entry").send().await.expect("query");
        let record = query.next().await.expect("record").expect("query result");
        assert_eq!(record.content_type(), "application/x-mcap");
        let content = record.bytes().await.expect("record bytes");
        assert!(
            content
                .windows(b"zstd".len())
                .any(|window| window == b"zstd"),
            "MCAP chunk uses configured Zstandard compression"
        );
        let messages = MessageReader::new(Cursor::new(content))
            .collect::<Result<Vec<_>, _>>()
            .expect("read MCAP messages");
        let schema = messages[0].channel.schema.as_ref().expect("ROS schema");
        assert_eq!(messages.len(), payloads.len());
        assert_eq!(
            messages
                .iter()
                .map(|message| message.log_time)
                .collect::<Vec<_>>(),
            (1..=payloads.len() as u64)
                .map(|index| index * 10_000)
                .collect::<Vec<_>>()
        );
        assert_eq!(messages[0].channel.topic, topic);
        assert_eq!(messages[0].channel.message_encoding, message_encoding);
        assert_eq!(schema.name, schema_name);
        assert_eq!(schema.encoding, schema_encoding);
        assert_eq!(schema.data.as_ref(), schema_data.as_bytes());
        assert_eq!(
            messages
                .iter()
                .map(|message| message.data.as_ref())
                .collect::<Vec<_>>(),
            payloads
        );
        match bucket.read_attachments("it/entry").await {
            Ok(attachments) => assert!(!attachments.contains_key(SCHEMA_ATTACHMENT_KEY)),
            Err(err) if err.status() == ErrorCode::NotFound => {}
            Err(err) => panic!("read attachments: {err:?}"),
        }
    }

    #[cfg(feature = "ros1")]
    #[tokio::test]
    async fn ci_reductstore_preserves_schema_after_ros1_pre_schema_record() {
        let suffix = unique_suffix();
        let bucket_name = format!("it-{suffix}");
        let url = reductstore_url();
        let client = reductstore_client().await;
        client
            .create_bucket(&bucket_name)
            .exist_ok(true)
            .send()
            .await
            .expect("create bucket");

        let mut cfg = remote_config(url, bucket_name.clone(), None, 300_000);
        cfg.mcap.enabled = true;
        let runtime = ReductInstance::new(cfg)
            .launch()
            .await
            .expect("launch remote");
        runtime
            .tx
            .send(Message::Data(Record {
                timestamp_us: 1,
                entry_name: "entry".to_string(),
                content: Bytes::from_static(b"raw-before-schema"),
                content_type: Some("application/ros1".to_string()),
                labels: HashMap::new(),
            }))
            .await
            .expect("send pre-schema data");
        runtime
            .tx
            .send(Message::Attachment(Attachment {
                entry_name: "entry".to_string(),
                key: SCHEMA_ATTACHMENT_KEY.to_string(),
                payload: json!({
                    "encoding": "ros1",
                    "schema": "string data\n",
                    "topic": "/chatter",
                    "schema_name": "std_msgs/String",
                }),
            }))
            .await
            .expect("send schema attachment");
        runtime.tx.send(Message::Stop).await.expect("send stop");
        runtime.task.await.expect("join remote");

        let bucket = client.get_bucket(&bucket_name).await.expect("get bucket");
        let mut query = bucket.query("it/entry").send().await.expect("query");
        let record = query.next().await.expect("record").expect("query result");
        assert_eq!(record.content_type(), "application/ros1");
        assert_eq!(
            record.bytes().await.expect("record bytes"),
            Bytes::from_static(b"raw-before-schema")
        );
        let attachments = bucket
            .read_attachments("it/entry")
            .await
            .expect("read schema attachment");
        assert!(attachments.contains_key(SCHEMA_ATTACHMENT_KEY));
    }

    #[cfg(feature = "ros1")]
    #[tokio::test]
    async fn ci_reductstore_flushes_pending_ros1_mcap_batch_on_stop() {
        assert_ros_mcap_batch(
            "ros1",
            "/chatter",
            "std_msgs/String",
            "string data\n",
            "application/ros1",
            "ros1msg",
            "ros1",
            &[b"\x05\0\0\0hello", b"\x05\0\0\0world"],
        )
        .await;
    }

    #[cfg(feature = "ros2")]
    #[tokio::test]
    async fn ci_reductstore_flushes_pending_ros2_mcap_batch_on_stop() {
        assert_ros_mcap_batch(
            "cdr",
            "/chatter",
            "std_msgs/msg/String",
            "string data\n",
            "application/cdr",
            "ros2msg",
            "cdr",
            &[
                b"\0\x01\0\0\x06\0\0\0hello\0",
                b"\0\x01\0\0\x06\0\0\0world\0",
            ],
        )
        .await;
    }
}
