# ReductStore Remote

Use this remote to write pipeline data to ReductStore.

## Documented TOML Example

```toml
# Remote definition path:
[remotes.reduct.local]

# Required: unique remote name referenced by pipelines.<name>.remote.


# Required: ReductStore base URL.
url = "http://localhost:8383"

# Required: ReductStore API token.
token_api = "***"

# Required: destination bucket name.
bucket = "my-bucket"

# Required: entry prefix prepended to every entry_name.
# Example: entry_name="time" -> stored as "ros_data/time".
prefix = "ros_data/"

# Optional batching controls:
# Max records before flush (default: 80, must be > 0).
batch_max_records = 80

# Max accumulated payload bytes before flush (default: 8388608, must be > 0).
batch_max_size_bytes = 8388608

# Periodic flush interval in milliseconds (default: 1000, must be > 0).
batch_max_interval_ms = 1000

# Optional: periodically resend missing attachments for known entries.
# Default: 300000 (enabled, every 5 minutes).
# Set to 0 to disable periodic resend.
attachments_resend_interval_ms = 300000

# Optional: package ROS records from each entry as self-contained MCAP files.
[remotes.reduct.local.mcap]
enabled = true

# Optional: compress MCAP chunks with "zstd" or "lz4". Omit for no compression.
compression = "zstd"

# Optional: create the bucket on startup if it does not exist.
# Omit this table to require the bucket to exist before starting reduct-bridge.
[remotes.reduct.local.create_bucket]
# Optional when create_bucket is configured: NONE, FIFO, or HARD (default: NONE).
quota_type = "FIFO"

# Required only for FIFO/HARD quota types.
# Accepted examples: 1073741824, "1GB", "512MB", "4GiB", "1.5TiB", "500 B".
# Accepted decimal units: B, K/KB, M/MB, G/GB, T/TB, P/PB, E/EB.
# Accepted binary units: Ki/KiB, Mi/MiB, Gi/GiB, Ti/TiB, Pi/PiB, Ei/EiB.
quota_size = "1GB"
```

## Runtime Notes

- Records are buffered and flushed by count, size, or interval.
- Enable `[remotes.reduct.<name>.mcap]` to store ROS1 and ROS2 records as MCAP files.
- Each MCAP file embeds the ROS message schema and serialized payloads with their original sample timestamps.
- Set `mcap.compression` to `zstd` or `lz4` to compress MCAP chunks. Omit it for no compression.
- When MCAP is enabled, ROS schemas are embedded in MCAP files instead of stored as ReductStore attachments.
- Pipeline labels are stored in the MCAP `reduct.record_labels` metadata index by message sequence.
- Records received before their ROS schema, and non-ROS records, continue to be stored directly.
- `attachments_resend_interval_ms` defaults to `300000` (enabled). Set it to `0` to disable periodic attachment resend.
- The resend loop writes only missing attachment keys for entries already observed by this running bridge instance.
- Invalid batching values (`0`) are not allowed.
- Buckets are not created automatically unless `[remotes.reduct.local.create_bucket]` is configured.
- Automatic bucket creation only applies when the configured bucket is missing; existing bucket settings are not changed.

## Changes

- `v0.1.0`: ReductStore remote introduced.
