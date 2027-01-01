# Airbyte TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Build connectors

- Implement typed sources and destinations or describe HTTP sources in YAML.
- Configure authentication, pagination, cursor state and retry policies for each source.

## Move data

- Read CSV files, Google Sheets and services such as GitHub, Shopify and Stripe.
- Read [Feather files and Arrow IPC streams](GUIDE.md#read-arrow-ipc-files-and-streams) with exact decimals, 64-bit IDs, nested values and timestamp precision. Discover fields even for an empty result.
- Write records to local files, Google Sheets or Google Cloud Pub/Sub.

## Resume a sync

- Persist checkpoints after the destination acknowledges a batch.
- Restart a local append sync from its saved state and replay the unfinished batch.

[Quick start](README.md#quick-start) · [Capabilities](README.md#capabilities) · [Resume local file syncs](README.md#resume-local-file-syncs)
