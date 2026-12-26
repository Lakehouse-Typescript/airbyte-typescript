# Airbyte TypeScript features

[Quick start](README.md#quick-start) · [airbyte-typescript](README.md)

## Build connectors

- Implement typed sources and destinations or describe HTTP sources in YAML.
- Configure authentication, pagination, cursor state and retry policies for each source.

## Move data

- Read CSV files, Google Sheets and services such as GitHub, Shopify and Stripe.
- Read Feather files with nested values and 64-bit integers. Infer the schema even for an empty file.
- Write records to local files, Google Sheets or Google Cloud Pub/Sub.

## Resume a sync

- Persist checkpoints after the destination acknowledges a batch.
- Restart a local append sync from its saved state and replay the unfinished batch.

[Quick start](README.md#quick-start) · [Capabilities](README.md#capabilities) · [Resume local file syncs](README.md#resume-local-file-syncs)
