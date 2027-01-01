# Airbyte connector and sync guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[File syncs](#sync-csv-files) · [Databases](#sync-postgresql-databases) · [Control plane](#run-the-control-plane) · [Connector development](#create-a-connector) · [Declarative sources](#run-a-declarative-http-source) · [Development](#development)

The CLI installs as `airbyte`, `airbyte-ts` and `airbyte-typescript`. Syncs accept Airbyte Protocol versions from `0.0.0` through `0.19.0`, with `0.2.0` as the default.

## Install connector drivers

The package root exports the protocol, runtime, engine, state, registry, JSONL, CSV and SQLite APIs. Each built-in source and destination has its own driver list. Run `npx airbyte drivers source postgres` or `npx airbyte drivers destination gcs` for an install command, then run that command in the application directory. The list covers additional formats and SSH tunnels where supported.

```ts
import { connectorDrivers, loadConnector } from 'airbyte-typescript';
console.log(connectorDrivers('postgres', 'source'));
const source = await loadConnector('postgres', 'source');
console.log(await source.spec());
```

For projects migrating from the combined root, move connector imports to the entry points shown in the examples below. Use `airbyte-typescript/control-plane` with `npm install pg @types/pg` for the combined store API. The local SQLite service starts with `npx airbyte serve` from the base install. For the standalone file reader, install `avsc parquet-typescript yauzl node-xlsx arrow-typescript` and import `airbyte-typescript/connectors/file-based`.

To keep the complete set of classes together, run `npx airbyte drivers all`, install the packages it lists and change the import path to `airbyte-typescript/all`. The CLI prints install commands for review. Your package manager controls installation and lockfiles.

## Checkpoints and concurrent writers

Keep one state type per checkpoint file. Each line holds an Airbyte state object or a `STATE` envelope. For `STREAM` checkpoints, the runtime resumes each stream from its latest entry. For `GLOBAL` or `LEGACY` checkpoints, it uses the latest snapshot. The runtime checks the state type before starting the sync and reports the file path and line of any message that needs correction.

Destinations can report `destinationStats.recordCount` for each checkpoint. Count every record received after filtering, including any reported in `rejectedRecordCount`. For example, 10 records received and 2 rejected gives 8 committed. The runtime checks the counts before saving progress and keeps the last verified checkpoint available for retry. For socket transfers, it compares counts when both connectors report them.

Local syncs reserve the state file for the duration of a run using a neighboring `.airbyte-lock.sqlite` file. A second sync using the same state file reports that it is already in use. The operating system releases the lock when the process exits, and the lock file can remain in place for future runs. Use a filesystem with SQLite locking support.

If releasing a state lock needs attention after a sync, the runtime emits a warning. Review the state store before starting the next sync. The completed sync result and its checkpoints remain available.

CSV and JSONL destinations coordinate writers through a neighboring `.airbyte-output-lock.sqlite` file. Writers wait for the current writer to finish and can be cancelled while waiting. Use one output path or symlinks to that path for writers sharing a file. The lock file can remain in place for future runs.

CSV and JSONL append add a separator after a complete final record when needed. CSV append reads the existing file to check record boundaries. If a write stopped partway through a record, repair that record before resuming.

The CLI validates options before opening configuration or destination files. Use each option once and provide the catalog with `--catalog` when selecting a configured sync mode.

Set `max_line_bytes` in either JSONL connector config to bound each record by its UTF-8 byte length, excluding the line ending. The default allows records of any size.

JSONL overwrite replaces the selected streams in a staged file and preserves
other streams and their original lines. The destination publishes the file
after the sync finishes, then acknowledges checkpoints. Use an explicit catalog
with `destination_sync_mode: "append"` to append each refresh.

The JSONL source supports full-refresh and incremental syncs. Incremental syncs use the source-owned line offset as their cursor, so later runs read records appended to the input file. Full refresh starts at the beginning of the file. Checkpoints are emitted at the configured interval and for empty inputs. JSONL and CSV checkpoints include SHA-256 fingerprints of the input bytes through the checkpoint and of the reader settings. Append to the existing file to continue a sync. For a replacement file or new CSV settings, use a fresh state file and destination. Each run verifies the saved prefix and checks each input block against the snapshot before emitting records. Appended data is available on the next sync.

Protocol JSONL, state files, actor and CLI configuration files, file-based JSON and JSONL, the control-plane API, the default HTTP reader, and declarative JSON decoders check that numbers retain their decimal value when serialized. To preserve values beyond JavaScript's numeric precision, provide them as JSON strings.

HTTP JSON readers validate UTF-8 before parsing records. Declarative JSON decoders also validate the configured character encoding when reading streamed items.

Use JSON-compatible values throughout each connector message. For non-finite numbers, `undefined`, circular references and other serialization errors, the runtime identifies the exact field to update.

<details>
<summary>Contents</summary>

- [Capabilities](#capabilities)
- [Quick start](README.md#quick-start)
- [Airbyte source](#airbyte-source)
- [Sync CSV files](#sync-csv-files)
- [GitHub source](#github-source)
- [Shopify source](#shopify-source)
- [Stripe source](#stripe-source)
- [HubSpot source](#hubspot-source)
- [Zendesk Support source](#zendesk-support-source)
- [Google Sheets source](#google-sheets-source)
- [Google Sheets destination](#google-sheets-destination)
- [Google Pub/Sub destination](#google-pubsub-destination)
- [Google Search Console source](#google-search-console-source)
- [Google Analytics 4 source](#google-analytics-4-source)
- [Linear source](#linear-source)
- [Amplitude source](#amplitude-source)
- [Mixpanel source](#mixpanel-source)
- [PostHog source](#posthog-source)
- [Google Ads source](#google-ads-source)
- [Google Drive source](#google-drive-source)
- [Gmail source](#gmail-source)
- [Google Calendar source](#google-calendar-source)
- [Google Tasks source](#google-tasks-source)
- [Intercom source](#intercom-source)
- [Asana source](#asana-source)
- [Slack source](#slack-source)
- [Notion source](#notion-source)
- [Jira source](#jira-source)
- [Airtable source](#airtable-source)
- [Build file-based sources](#build-file-based-sources)
- [Amazon S3 source](#amazon-s3-source)
- [Sync ClickHouse](#sync-clickhouse)
- [Sync Databricks Lakehouse](#sync-databricks-lakehouse)
- [Sync SQLite databases](#sync-sqlite-databases)
- [Read DuckDB tables and views](#read-duckdb-tables-and-views)
- [Write records to DuckDB](#write-records-to-duckdb)
- [Sync DynamoDB tables](#sync-dynamodb-tables)
- [Write streams to DynamoDB](#write-streams-to-dynamodb)
- [Sync PostgreSQL databases](#sync-postgresql-databases)
- [Sync MySQL databases](#sync-mysql-databases)
- [Sync Microsoft SQL Server databases](#sync-microsoft-sql-server-databases)
- [Sync Oracle databases](#sync-oracle-databases)
- [Sync BigQuery datasets](#sync-bigquery-datasets)
- [Sync Snowflake tables](#sync-snowflake-tables)
- [Sync Salesforce objects](#sync-salesforce-objects)
- [Sync Kafka topics](#sync-kafka-topics)
- [Sync Elasticsearch indexes](#sync-elasticsearch-indexes)
- [Write Iceberg tables to S3 Data Lake](#write-iceberg-tables-to-s3-data-lake)
- [Sync MongoDB collections](#sync-mongodb-collections)
- [Run process connectors](#run-process-connectors)
- [Create a file-transfer connector](#create-a-file-transfer-connector)
- [Run the control plane](#run-the-control-plane)
  - [Actor OAuth](#actor-oauth)
  - [Cron formats](#cron-formats)
- [Connector definitions](#connector-definitions)
- [Browse the public connector catalog](#browse-the-public-connector-catalog)
- [Run protocol commands](#run-protocol-commands)
- [Create a connector](#create-a-connector)
- [Build an HTTP source](#build-an-http-source)
- [Sync Facebook Marketing](#sync-facebook-marketing)
- [Sync TikTok Marketing](#sync-tiktok-marketing)
- [Sync Amazon Ads](#sync-amazon-ads)
- [Sync Amazon Seller Partner](#sync-amazon-seller-partner)
- [Run a declarative HTTP source](#run-a-declarative-http-source)
  - [Typed request bodies](#typed-request-bodies)
  - [Pagination reset](#pagination-reset)
  - [Request window splitting](#request-window-splitting)
  - [HTTP response decoding](#http-response-decoding)
  - [Expanding nested records](#expanding-nested-records)
  - [Record transformations](#record-transformations)
  - [API call budgets](#api-call-budgets)
  - [Selective authentication](#selective-authentication)
  - [Rate-limited multi-token authentication](#rate-limited-multi-token-authentication)
  - [Custom authentication](#custom-authentication)
  - [JWT authentication](#jwt-authentication)
  - [Session-token authentication](#session-token-authentication)
  - [Parent-derived stream partitions](#parent-derived-stream-partitions)
  - [Grouped partitions](#grouped-partitions)
  - [Combined response extraction](#combined-response-extraction)
  - [FileUploader attachments](#fileuploader-attachments)
  - [File-backed schemas](#file-backed-schemas)
- [Development](#development)

</details>

## Capabilities

- Build source and destination connectors against typed Airbyte interfaces.
- Build HTTP API sources with reusable API key, bearer, basic, and OAuth 2.0 authentication, pagination, custom TypeScript requesters and backoff strategies, retry handling, and incremental cursor state.
- Run declarative YAML HTTP sources with simple and asynchronous retrievers, reusable requesters and typed text, URL-encoded, JSON, and GraphQL request bodies, shared HTTP API call budgets, Dpath, combined, and streaming CSV response extractors, FileUploader attachment staging, nested record expansion, API key, bearer, basic, OAuth, JWT, selective, custom, rate-limited multi-token, modern session-token, and legacy session-token authentication, pagination, record filters, list, parent-derived, union, grouped, and custom TypeScript partitions, per-partition cursor state, JSON, XML, CSV, JSON Lines, line-oriented text, Gzip, ZIP, and streaming JSON Items decoders, and AddFields, RemoveFields, KeysToLower, KeysToSnakeCase, KeysReplace, FlattenFields, DpathFlattenFields, and custom TypeScript record transformations.
- Run the `spec`, `check`, `discover`, `read`, and `write` protocol commands over JSONL, including optional destination catalog discovery.
- Validate Airbyte message envelopes, configured catalogs, and connector setup results against the bundled protocol schema, including documented null semantics and one-payload-per-envelope rules.
- Keep destination records aligned with configured JSON schemas across nested objects, arrays, references, and schema-defined dynamic properties.
- Execute local source-to-destination syncs with configuration validation and ordered state acknowledgements.
- Stop a sync when either connector reports `INCOMPLETE` for a selected stream. Earlier acknowledged checkpoints remain available for retry. Status updates for deselected streams are still visible to observers.
- Transfer records over a shared Unix socket using Protobuf when available, with JSONL fallback when both connectors advertise a compatible data channel.
- Stage file references in a shared per-sync directory for process and Docker connectors.
- Run stream refreshes with remove-records or retain-records behavior.
- Apply per-stream field selection to records before mapper transforms while retaining required cursor and primary-key fields.
- Persist the latest acknowledged state for every stream atomically between syncs.
- Scale PostgreSQL sync processing across worker processes with independent job claims, live-owner recovery, and shared cancellation requests. SQLite also persists cancellation requests across connections and honors them during recovery.
- Accept per-stream destination acknowledgements in stream order and global acknowledgements in global order.
- Run TypeScript connector modules or external Airbyte protocol processes.
- Use the built-in JSONL file source and destination for local pipelines.
- Read CSV files as typed Airbyte streams and write stream records to CSV files with append or overwrite.
- Build file-based sources with pluggable local, HTTPS, Amazon S3, Google Cloud Storage, Azure Blob Storage, and SFTP readers, path globs, raw-file transfer, streaming CSV, JSON, JSON Lines, and Avro parsing, Excel and Excel Binary Workbook sheets, fixed-width text, Feather, YAML, row-group Parquet reads, schema inference, and per-file incremental state.
- Read Amazon S3 CSV, JSON Lines, Avro, and Parquet streams with IAM user, IAM role, or default AWS credentials, object globs, and incremental file state.
- Write stream records to Amazon S3 as CSV, JSON Lines, Avro, or Parquet files, with append and overwrite modes, cleanup of previous stream files, and AWS credential-chain or access-key authentication.
- Write typed Iceberg tables through S3 Data Lake with REST, Nessie, Polaris, or AWS Glue catalogs, append, overwrite, append-dedup, and destination catalog discovery.
- Write stream records to Google Cloud Storage as CSV, JSON Lines, Avro, or Parquet files, with append and overwrite modes, cleanup of previous stream files, and Application Default Credentials or service-account authentication.
- Publish stream records to Google Cloud Pub/Sub with append sync, per-stream ordering, and configurable message batching.
- Write stream records to Azure Blob Storage as CSV, JSON Lines, Avro, or Parquet files, with append and overwrite modes, cleanup of previous stream files, and shared-key or SAS-token authentication.
- Write stream records to SFTP as CSV, JSON Lines, Avro, or Parquet files, with append and overwrite modes, cleanup of previous stream files, password, private-key, or SSH-agent authentication, and optional host-key pinning.
- Write stream records to Amazon Redshift typed tables through gzip JSON S3 staging and `COPY`, with append, overwrite, and append-dedup sync modes.
- Discover Amazon Redshift tables and views and read them with full-refresh or user-cursor incremental syncs through TLS.
- Discover ClickHouse tables and read full-refresh or cursor-based incremental streams over HTTP(S) or an SSH bastion; write typed tables with append, overwrite, ReplacingMergeTree append-dedup, and self-managed replicated-cluster support.
- Write stream records to Databricks Lakehouse as typed Delta tables with append, overwrite, and append-dedup modes, OAuth service-principal or personal access token authentication, and Unity Catalog volume staging.
- Write Airbyte raw-record tables to DuckDB database files or MotherDuck, with namespace-aware schemas, append and overwrite sync modes, batched writes, destination catalog discovery, and MotherDuck API key authentication.
- Read DuckDB tables and views across schemas with full-refresh or cursor-based incremental syncs, schema-aware namespaces, local database files, and MotherDuck authentication.
- Read full-refresh or cursor-based incremental streams from SQLite tables and write to SQLite with append, overwrite, or append-dedup.
- Discover PostgreSQL tables and views, run cursor-based or Xmin incremental reads or logical replication CDC, and write batches with append, overwrite, or append-dedup through direct or SSH-bastion connections.
- Discover MySQL tables and views, run cursor-based incremental reads or binlog CDC, and write batches with append, overwrite, or append-dedup through direct or SSH-bastion connections.
- Discover Microsoft SQL Server tables and views across schemas, run full-refresh, cursor-based incremental, or CDC snapshot-and-incremental reads, and write batches with append, overwrite, or append-dedup through direct or SSH-bastion connections.
- Discover Oracle tables and views, run full-refresh or cursor-based incremental reads, and write batches with append, overwrite, or append-dedup through direct or SSH-bastion connections.
- Discover DynamoDB tables, infer nested item schemas, read full-refresh or cursor-based incremental scans with resumable checkpoints, and authenticate with access keys or an assumed IAM role.
- Discover BigQuery tables, views, and snapshots, read full-refresh or cursor-based incremental streams, and write with Cloud Storage staged load jobs or batched inserts.
- Discover Snowflake tables and views, read full-refresh or cursor-based incremental streams, and write typed tables with append, overwrite, or append-dedup using internal-stage batches and key-pair, programmatic access token, or username and password credentials.
- Discover queryable Salesforce standard and custom objects, read with REST pagination or Bulk API 2.0, and checkpoint full-refresh or lookback-aware incremental syncs with refresh-token or client-credentials authentication.
- Read Google Ads customers, campaigns, ad groups, ads, criteria, labels, geographic, keyword, shopping, and account performance reports with OAuth 2.0, manager account discovery, incremental date windows, and custom GAQL queries.
- Read TikTok Marketing advertisers, campaigns, ad groups, ads, audiences, and hourly, daily, lifetime, and country reports with production OAuth or sandbox access tokens, advertiser discovery, and incremental report cursors.
- Read Amazon Ads profiles, sponsored campaign entities, recommendations, Attribution reports, and summary or daily performance reports with regional OAuth, marketplace selection, and incremental reporting.
- Read GitHub repositories, issues, comments, pull requests, review comments, commits, and repository metadata with personal access tokens, GitHub Enterprise API URLs, repository patterns, REST pagination, rate-limit waits, and per-repository incremental checkpoints.
- Read Sentry events, issues, projects, project details, and releases with bearer tokens, regional or self-hosted endpoints, link-header pagination, and per-project incremental cursors.
- Read GitLab groups, projects, memberships, issues, merge requests, pipelines, jobs, and related metadata with paginated REST API access, personal access tokens or OAuth, group and project discovery, and incremental cursors.
- Read Linear issues, projects, teams, users, comments, cycles, initiatives, customer requests, issue history, and related metadata with GraphQL pagination, API key or OAuth authentication, incremental `updatedAt` cursors, and workspace-aware rate limits.
- Read Amplitude annotations, cohorts, active-user reports, average session length, event metadata, and event exports with API key and secret authentication, EU region selection, date-based incremental sync, automatic export window splitting, and cost-aware rate limiting.
- Read Mixpanel cohorts, users, annotations, funnels, cohort members, and event exports with service-account or project-secret authentication, US or EU regions, dynamic property discovery, and date-based incremental sync.
- Read PostHog projects, annotations, cohorts, events, feature flags, insights, and persons with personal API-key authentication, configurable Cloud or self-hosted endpoints, project partitions, and incremental event windows.
- Read Google Analytics 4 preset reports and custom reports across configured properties, with service-account or OAuth credentials, dynamic schemas, property metadata, and offset pagination.
- Read Shopify shop details, orders, customers, and products through the Admin GraphQL API with cursor pagination, incremental `updatedAt` checkpoints, lookback, and GraphQL cost-aware pacing.
- Discover MongoDB collections with sampled BSON schemas, read full-refresh or incremental change streams, checkpoint snapshots and resume tokens per collection, and write each stream to MongoDB collections in Airbyte's raw-record format.
- Read Elasticsearch indices with full-refresh pagination and write JSON documents to namespace-aware indexes with bulk writes, append and overwrite modes, TLS certificates, API-key or basic authentication, and SSH bastion support.
- Browse Airbyte OSS connector metadata and run registry connectors as version-pinned Docker actors.
- Read Airbyte Cloud and self-managed workspace, connection, and job metadata, with incremental job checkpoints.
- Create and manage versioned declarative source definitions with the visual HTTP API Builder or full YAML editor, including query parameters, headers, JSON and form bodies, and page, offset, and cursor pagination.
- Complete spec-driven source and destination OAuth 2.0 flows through the workbench or Public API, including reauthorization, workspace credential overrides, and encrypted OAuth secrets.
- Create workspace tags, assign them to connections, filter by tag, and review each connection’s latest sync status.
- Edit connection streams, sync modes, and schedules from the workbench, and inspect job attempts with recent connector events.
- Route destination streams to the destination default, mirrored source namespaces, or a custom namespace format, with connection-wide stream prefixes.
- Choose a per-connection schema change policy that propagates changes, keeps them ready for review, or pauses syncs.
- Start connection sync, clear, and incremental refresh jobs with stream-aware controls.
- Delete sources and destinations with their connections while retaining job history in `includeDeleted` listings.
- Apply `CONNECTOR_CONFIG` updates by merging and validating them against the connector specification.

The protocol schema in `spec/airbyte_protocol_v0.yaml` is sourced from [airbytehq/airbyte-protocol](https://github.com/airbytehq/airbyte-protocol). Its MIT license is included alongside it.

Configured cursor fields and keys for keyed destination modes are checked against the discovered and configured schemas. Nested paths can use object properties, array items, local references, and composed schemas. Source-declared primary keys can use fields allowed by an open schema, while user-selected fields must be declared. Source-managed cursors remain under the source connector’s control.

## Airbyte source

The built-in Airbyte source reads workspaces, connections, and jobs from Airbyte Cloud or a self-managed deployment. Workspaces and connections sync as full refresh; jobs use `lastUpdatedAt` for incremental checkpoints and are read for the connections in the Connections stream.

`airbyte-source.json`:

```json
{
  "client_id": "application-client-id",
  "client_secret": "application-client-secret",
  "start_date": "2025-01-01T00:00:00Z",
  "api_base_url": "http://127.0.0.1:8000/api/public/v1"
}
```

Create an application with read access to the workspaces, connections, and jobs you want to sync. `api_base_url` accepts the full API prefix for a local or custom deployment. For Airbyte Cloud, omit it; for a self-managed HTTPS host, set `host` to the hostname.

Use `airbyte` as the source connector in a CLI sync or select **Airbyte metadata** in the workbench.

## Sync CSV files

The built-in CSV source discovers one stream from the header row and preserves cell values as strings, keeping identifiers and leading zeros intact. Set `has_header` to `false` to read a headerless file; `column_names` can name its fields, and otherwise the source uses `column_1`, `column_2`, and so on. Set `delimiter` for tab-separated or other delimited files and `null_values` for source values that should become null. Incremental syncs checkpoint their row position, including empty rows. The CSV destination writes one configured stream per file, adds a header from the stream schema, and quotes fields containing delimiters, quotes, or line breaks. Append adds records to the existing file. Overwrite stages a replacement file and publishes it when the sync finishes; clear jobs remove the selected file.

CSV reads confirm configured column names before emitting records. Refresh the stream schema after changing column names.

CSV output uses declared column order, including fields from local schema references and composed schemas.

Use separate local files for the source, destination, and CLI checkpoint. CSV and JSONL syncs check for matching paths, including symbolic and hard links. A waiting file operation can be cancelled while another operation holds the file.

For chunked input, import `CsvRowParser` from `airbyte-typescript/connectors/csv-file`. Each call to `push(text)` returns its own batch of complete records. Keep those batches for later processing and call `finish()` once to collect the final record. The parser preserves quoted line breaks and recognizes Unicode delimiters, quotes and escapes even across chunk boundaries.

### Recovering an incremental file sync

For a single stream in incremental append mode, the CSV and JSONL destinations stage each batch until the next checkpoint or successful end of input. A read error discards the staged batch. Choose the recovery path based on which part of the file changed.

- **A partial record follows the checkpoint.** Complete or remove the partial record, then rerun with the same input, destination and state paths. The reader verifies the saved prefix and resumes at the first uncommitted record.
- **The checkpoint covers edited bytes or a damaged tail.** Keep the original files for reconciliation. Rebuild with a fresh destination and state file, then verify the result before switching over.

Airbyte provides [at-least-once delivery](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/incremental-append). If the process stops between writing durable output and saving state, the next run can replay records. Check the destination for repeats when reconciling that batch.

`csv-source.json`:

```json
{
  "path": "customers.csv",
  "stream_name": "customers",
  "delimiter": ",",
  "has_header": true
}
```

`csv-destination.json`:

```json
{
  "path": "output.csv",
  "delimiter": ","
}
```

Run a CSV-to-CSV sync with the standard CLI:

```sh
airbyte sync --source csv-file --source-config csv-source.json \
  --destination csv-file --destination-config csv-destination.json \
  --state .airbyte-state.json
```

When `--catalog` is omitted, full refreshes prefer destination overwrite when
supported. Supply a configured catalog with `destination_sync_mode: "append"`
to retain existing output and append each refresh. Incremental streams prefer
append when available. Choose append, append-dedup, update, or soft-delete for
incremental streams, and full refresh for destination overwrite.

## GitHub source

Repository selection accepts the current `repositories` array and the legacy space-separated `repository` field. When both are present, the array takes precedence.

The built-in GitHub source reads repositories, issues, comments, pull requests, review comments, commits, and repository metadata. It accepts a personal access token and supports GitHub Enterprise REST API URLs. Select repositories with `owner/repository`, `owner/*`, or `*` for repositories available to the token. Incremental streams begin at `start_date` and keep checkpoints per repository. The `lookback_window_minutes` setting controls replay, and records at the checkpoint boundary are included.

`github-source.json`:

```json
{
  "access_token": "github-personal-access-token",
  "repositories": ["airbytehq/airbyte"],
  "start_date": "2024-01-01T00:00:00Z"
}
```

Set `api_url` to the REST API base URL for GitHub Enterprise Server. The default is `https://api.github.com/`.

## Shopify source

The built-in Shopify source reads shop details, orders, customers, and products through the Admin GraphQL API. Create a custom app with the read scopes for the streams you plan to sync, then provide its Admin API access token.

`shopify-source.json`:

```json
{
  "shop": "example.myshopify.com",
  "access_token": "shopify-admin-api-access-token",
  "start_date": "2024-01-01T00:00:00Z"
}
```

The source defaults to Shopify API version `2026-10` and accepts `api_version`, `page_size`, and `lookback_window_minutes` overrides.

## Stripe source

The built-in Stripe source reads account, charge, customer, invoice, payment intent, payout, price, product, refund, subscription, balance transaction, and event data. It uses Stripe's list API pagination and incremental `created` cursors.

`stripe-source.json`:

```json
{
  "api_key": "sk_live_read_only_key",
  "start_date": "2024-01-01T00:00:00Z"
}
```

Use a restricted key with read access to the selected resources. The source accepts an optional connected `account_id`, `api_base_url`, `stripe_api_version`, `lookback_window_days`, `page_size`, and `call_rate_limit_per_second`.

## HubSpot source

The built-in HubSpot source reads contacts, companies, deals, tickets, and owners. CRM objects support full refresh and incremental sync using HubSpot's CRM Search API. Create a Service Key with the read scopes for the streams you want to sync, or use an existing Private App access token.

`hubspot-source.json`:

```json
{
  "access_token": "hubspot-service-key",
  "start_date": "2024-01-01T00:00:00Z",
  "properties": {
    "contacts": ["email", "firstname", "lastname"],
    "deals": ["dealname", "amount", "dealstage"]
  }
}
```

CRM object streams default to API version `2026-09` and accept `api_version`, `api_base_url`, `lookback_window_minutes`, `page_size`, and `call_rate_limit_per_second` overrides. Their first incremental sync paginates the object list, then later syncs use CRM Search with an `updatedAt` checkpoint. Use `crm.objects.contacts.read`, `crm.objects.companies.read`, `crm.objects.deals.read`, and `crm.objects.tickets.read` for their matching streams; owners use `crm.objects.owners.read`.

## Zendesk Support source

The built-in Zendesk source reads tickets, users, organizations, and groups. Tickets and users use cursor-based incremental exports, organizations use time-based incremental exports, and all four streams support cursor-paginated full refreshes. OAuth refresh-token authentication is the default, and the source persists rotated refresh tokens during control-plane syncs. API-token authentication is also available for existing Zendesk setups.

`zendesk-source.json` with OAuth:

```json
{
  "subdomain": "support-team",
  "auth_type": "OAuth",
  "client_id": "zendesk-oauth-client-id",
  "client_secret": "zendesk-oauth-client-secret",
  "refresh_token": "zendesk-refresh-token",
  "start_date": "2024-01-01T00:00:00Z"
}
```

For API-token authentication, set `auth_type` to `ApiToken` and provide `email` and `api_token`. Both authentication methods accept optional `api_base_url` and `page_size` overrides.

## Google Sheets source

The built-in Google Sheets source reads one spreadsheet at a time and exposes each non-empty grid tab as a full-refresh stream. Cell values are emitted as strings, and duplicate headers receive distinct column names. Configure either Google OAuth credentials or a service-account key, then provide a spreadsheet URL or ID.

`google-sheets-source.json`:

```json
{
  "credentials": {
    "auth_type": "Service",
    "service_account_info": "{\"type\":\"service_account\",\"client_email\":\"reader@example.iam.gserviceaccount.com\",\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n...\\n-----END PRIVATE KEY-----\\n\"}"
  },
  "spreadsheet_id": "https://docs.google.com/spreadsheets/d/example-spreadsheet-id/edit",
  "batch_size": 250000,
  "stream_name_overrides": [
    { "source_stream_name": "Sheet1", "custom_stream_name": "sales_data" }
  ]
}
```

For OAuth, set `credentials.auth_type` to `Client` and provide `client_id`, `client_secret`, and `refresh_token`. The source also accepts `num_workers`, `names_conversion`, `read_empty_header_columns`, and column-name conversion options for leading numbers and letter-number pairs. Share the spreadsheet with the service account email when using a service-account key.

## Google Sheets destination

The built-in Google Sheets destination writes each configured stream to a worksheet in one spreadsheet. It supports append, overwrite, and append-dedup sync modes. New column headers are sorted by name, and existing header positions are preserved as schemas evolve. Record values are written as strings, and nested values are serialized as JSON. Large cell values are capped at the Google Sheets cell limit.

`google-sheets-destination.json`:

```json
{
  "credentials": {
    "auth_type": "Service",
    "service_account_info": "{\"type\":\"service_account\",\"client_email\":\"writer@example.iam.gserviceaccount.com\",\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n...\\n-----END PRIVATE KEY-----\\n\"}"
  },
  "spreadsheet_id": "https://docs.google.com/spreadsheets/d/example-spreadsheet-id/edit",
  "write_batch_size": 500
}
```

For OAuth, set `credentials.auth_type` to `Client` and provide `client_id`, `client_secret`, and `refresh_token`. Share the spreadsheet with the service account email when using a service-account key. `append_dedup` keeps the latest received values for each configured or source-defined primary key and applies CDC deletes and truncations. Partial updates preserve omitted fields and clear fields explicitly set to null. Primary keys use non-empty scalar values within the Google Sheets cell limit. Overwrite streams use hidden staging worksheets and publish together while preserving target worksheet IDs. Runs with overwrite streams release checkpoints after all streams finish.

The spreadsheet needs capacity for the staging worksheets during an overwrite. After an abrupt process termination, hidden worksheets named `__airbyte_stage_*` can be removed once the sync has stopped. Append streams in a retried mixed run can replay records.

## Resume local file syncs

For a TypeScript sync, import `JsonlFileSource` and `JsonlFileDestination` from `airbyte-typescript/connectors/jsonl-file`,
`runLocalSync` from `airbyte-typescript/engine` and `FileStateStore` from
`airbyte-typescript/state`. For incremental append, use the same state file
on each run. The destination confirms a checkpoint after it writes the batch.
Append complete records to the input before the next run. For repairs, follow
[the recovery steps](#recovering-an-incremental-file-sync) to choose between
resuming from the confirmed prefix and rebuilding into a fresh destination.

## Commit a streaming pipeline at each checkpoint

Use `checkpointDestination` with `runLocalSync`, `destinationConfig: {}` and append mode.
The callback receives a single-pass stream of record payloads and the sync's cancellation signal.
For example, a SeaTunnel pipeline can commit a SQLite transaction for each interval.

```ts
import { checkpointDestination } from 'airbyte-typescript/engine';
import { airbyteRows, parseSchema, pipeline } from 'seatunnel-typescript';

const schema = parseSchema({ fields: { id: 'bigint', amount: 'decimal(38,2)' } });
const destination = checkpointDestination((records, signal) =>
  pipeline(airbyteRows(records, { schema })).write(
    { plugin_name: 'Jdbc', url: 'jdbc:sqlite:shop.db', table: 'orders', primary_keys: ['id'] },
    { signal },
  ),
);
```

Drain each interval and resolve the callback after the writes commit. The destination then
acknowledges the original state. Empty checkpoints pass through directly. A final interval
at end of input also commits. The source controls interval size and the writer controls read speed.

Use a stable upsert key for replay if a process stops between commit and state persistence.
For mixed streams include the stream identity in the key. A stream checkpoint advances only
its own cursor, even when the transaction contains records from several streams.
See the [complete incremental example](https://github.com/Lakehouse-Typescript/seatunnel-typescript/blob/main/docs/airbyte.md).

## Google Pub/Sub destination

Install the adapter SDK alongside Airbyte with `npm install airbyte-typescript @google-cloud/pubsub`. The connector loads the SDK when it opens a client. Local file syncs need only `airbyte-typescript`.

The built-in Google Pub/Sub destination appends records from every configured stream to one topic. It publishes the Airbyte record envelope with _stream and optional _namespace message attributes. Messages can be ordered by stream and batched by delay, element count, and request size.

Give the service account Pub/Sub Editor access in the configured project, then provide its JSON key below.

pubsub-destination.json:

~~~json
{
  "project_id": "example-project",
  "topic_id": "airbyte-records",
  "credentials_json": "{\"type\":\"service_account\",\"client_email\":\"writer@example-project.iam.gserviceaccount.com\",\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n...\\n-----END PRIVATE KEY-----\\n\"}",
  "ordering_enabled": false,
  "batching_enabled": true,
  "batching_delay_threshold": 10,
  "batching_element_count_threshold": 100,
  "batching_request_bytes_threshold": 1000000
}
~~~

## Google Search Console source

The built-in Google Search Console source reads configured Search Console properties and their sitemaps, then syncs Search Analytics reports by date, country, device, page, query, and search appearance. Analytics streams support full refresh and incremental syncs with a daily date cursor. Custom reports can add combinations of date, country, device, page, and query dimensions.

## Google Analytics 4 source

The built-in Google Analytics 4 source reads preset reports and custom reports from configured GA4 properties. It supports OAuth credentials and service-account keys, property metadata, report dimensions and metrics, and Airbyte's declarative report pagination and schema discovery.

Configure `property_ids` as an array of numeric property IDs and choose `credentials.auth_type` as `Client` or `Service`. Add custom report definitions to `custom_reports_array`; each report can name its dimensions and metrics. Preset and custom report streams are created per property by default, with the optional `single_stream_per_report` setting to combine properties.

## Linear source

The built-in Linear source reads the complete stream catalog for issues, projects, teams, users, comments, cycles, labels, workflow states, attachments, initiatives, customer requests, and related metadata. Streams with an `updatedAt` cursor support incremental sync; lookup and history streams use full refresh. Customer Requests streams are available when the feature is enabled in the Linear workspace.

`linear-source.json`:

```json
{
  "credentials": {
    "auth_type": "API Key",
    "api_key": "linear-personal-api-key"
  },
  "start_date": "2025-01-01T00:00:00.000Z",
  "num_workers": 4
}
```

OAuth 2.0 uses `credentials.auth_type: "OAuth2.0"` with `client_id`, `client_secret`, and `refresh_token`. The connector refreshes and persists rotating OAuth tokens through the control plane.

## Amplitude source

The built-in Amplitude source reads annotations, cohorts, active-user reports, average session length, the event catalog, and event exports. It supports standard and EU data regions, Basic authentication with an API key and secret key, incremental report and event streams, automatic splitting of oversized event export windows, and cost-aware API pacing.

Configure `api_key`, `secret_key`, and `start_date` in UTC. The default event request window is 24 hours, and active users are grouped by country. Set `data_region` to `EU Residency Server` for projects hosted in the EU data center; `request_time_range` and `active_users_group_by_country` customize the corresponding stream behavior.

## Mixpanel source

The built-in Mixpanel source reads cohorts, user profiles, annotations, funnels, cohort members, and raw event exports. It supports Service Account credentials and Project Secret authentication, US and EU regions, dynamic event and user property schemas, and incremental cursors for event and query streams.

## PostHog source

The built-in PostHog source reads projects, annotations, cohorts, events, feature flags, insights, and persons. Configure a personal API key, start date, and a PostHog Cloud, EU, or self-hosted base URL. Event reads keep separate incremental timestamps for each project and request configurable time windows.

Set `credentials.option_title` to `Service Account` with `username`, `secret`, and `project_id`, or to `Project Secret` with `api_secret`. The connector defaults to the project timezone `US/Pacific`, one year of historical data, and a 30-day export window. `start_date`, `end_date`, `region`, `select_properties_by_default`, `date_window_size`, `page_size`, and `export_lookback_window` control the sync window and discovered properties.

Event exports preserve UTF-8 text and numeric values, and checkpoints advance after a complete, valid export window. For high-volume projects, a smaller `date_window_size` keeps each export manageable.

## Google Ads source

The built-in Google Ads source reads customer metadata, campaigns, ad groups, ads, bidding strategies, labels, targeting criteria, audiences, and user interests. Its reports cover account and campaign performance, geographic and user locations, display and search keywords, shopping products, and clicks. It discovers accessible accounts and linked customers under manager accounts. OAuth 2.0 refresh-token credentials are supported, along with manually supplied access tokens.

Report streams support full refresh and incremental syncs using the account time zone and daily date cursor. Set start_date, end_date, and conversion_window_days to shape report windows. Add custom reports through custom_queries_array, with a stream name, GAQL query, and optional primary_key. Custom queries that select segments.date support incremental syncs. The campaign_criterion, ad_group_criterion, and ad_listing_group_criterion streams use Change Status for incremental additions, updates, and removal tombstones; their first incremental sync reads the current criteria, and subsequent reads checkpoint changes per customer. Google Ads retains Change Status history for 90 days. Google Ads API access is configured on the Google Cloud project that owns the OAuth credentials.

`google-search-console-source.json`:

```json
{
  "site_urls": ["https://www.example.com/", "sc-domain:example.org"],
  "start_date": "2025-01-01",
  "data_state": "final",
  "requests_per_minute": 60,
  "authorization": {
    "auth_type": "Client",
    "client_id": "google-oauth-client-id",
    "client_secret": "google-oauth-client-secret",
    "refresh_token": "google-refresh-token"
  },
  "custom_reports_array": [
    { "name": "country_by_device", "dimensions": ["country", "device"] }
  ]
}
```

For service-account authentication, set `authorization.auth_type` to `Service`, provide `service_account_info` as the serialized service-account JSON, and set `email` to the account to impersonate. OAuth uses the `webmasters.readonly` scope. `data_state` accepts `final` or `all`.

## Google Drive source

The built-in Google Drive source reads files from a folder and its nested folders. Record mode uses the configured file format; the `text` format extracts Google Docs and Slides as text, and Google Sheets can be read with the `excel` format. Raw-file mode stages the original files and exports native Google Docs, Sheets, Slides, and Drawings to DOCX, XLSX, PPTX, and PDF. Permission mode emits file ACLs and can include workspace users, groups, and group membership.

`google-drive-source.json`:

```json
{
  "folder_url": "https://drive.google.com/drive/folders/example-folder-id",
  "credentials": {
    "auth_type": "Service",
    "service_account_info": "{\"type\":\"service_account\",\"client_email\":\"reader@example.iam.gserviceaccount.com\",\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n...\\n-----END PRIVATE KEY-----\\n\"}"
  },
  "delivery_method": { "delivery_type": "use_records_transfer" },
  "streams": [
    { "name": "documents", "format": "text" },
    { "name": "spreadsheets", "format": "excel" }
  ]
}
```

Use `delivery_method.delivery_type: "use_file_transfer"` to copy raw files while preserving the folder structure. Use `use_permissions_transfer` to read file ACLs; set `include_identities_stream` to `false` when only ACLs are needed, or provide `domain` to scope the Google Workspace directory lookup. OAuth credentials use `credentials.auth_type: "Client"` with `client_id`, `client_secret`, and `refresh_token`; service accounts use `credentials.auth_type: "Service"` with the serialized key JSON.

Permission syncs check each listed file for inherited access changes. Anyone links set `publicly_accessible`; domain grants reference `domain:<name>` groups populated from directory users with matching primary email domains. Permission records use the time the ACL change was observed as their cursor.

When a previously exported file leaves the selected listing, the next permission sync emits an empty ACL for its ID. The connector checks that Drive returned a complete listing before reconciling permissions.

Drive downloads verify available version metadata after streaming. Version-aware checkpoints read existing files once to establish their version fingerprints.

## Gmail source

The built-in Gmail source reads the authenticated mailbox profile, drafts, labels and label details, message and thread summaries, and full message and thread details. `messages_details` supports incremental sync using Gmail's `internalDate` cursor; the other streams use full refresh. Configure a Google OAuth refresh token with the `gmail.readonly` scope.

`gmail-source.json`:

```json
{
  "credentials": {
    "client_id": "your-google-oauth-client-id",
    "client_secret": "your-google-oauth-client-secret",
    "refresh_token": "your-google-oauth-refresh-token"
  },
  "start_date": "2024-01-01T00:00:00Z",
  "include_spam_and_trash": false
}
```

Set `include_spam_and_trash` to `true` to include messages and threads from those folders. Set `start_date` to bound message, draft, and thread reads; leaving it unset reads the mailbox history from its beginning.

## Google Calendar source

The built-in Google Calendar source reads colors, user settings, calendar-list entries, calendar resources, events, sharing rules, and free/busy intervals. It reads all accessible calendars by default; set `calendarid` to focus event, ACL, and free/busy streams on one calendar. The `events` stream supports incremental sync using event `updated` timestamps and includes cancellation records.

`google-calendar-source.json`:

```json
{
  "credentials": {
    "auth_type": "manual",
    "client_id": "your-google-oauth-client-id",
    "client_secret": "your-google-oauth-client-secret",
    "refresh_token": "your-google-oauth-refresh-token"
  },
  "calendarid": "",
  "start_date": "2024-01-01T00:00:00Z"
}
```

Authorize the OAuth client with `calendar.readonly` and `calendar.acls.readonly` scopes. `calendarid` accepts a calendar ID or `primary`; `calendarlist` and `calendars` always describe the account's calendar list. Leave `start_date` empty to start event history at 2000-01-01 UTC.

## Google Tasks source

The built-in Google Tasks source reads task lists and their tasks through the `tasks` and `lists_tasks` streams. Both streams support incremental sync using the `updated` timestamp. Set `start_date` to the UTC timestamp where the initial sync begins; `records_limit` controls page size and defaults to `50`.

`google-tasks-source.json`:

```json
{
  "credentials": {
    "auth_type": "Client",
    "client_id": "your-google-oauth-client-id",
    "client_secret": "your-google-oauth-client-secret",
    "refresh_token": "your-google-oauth-refresh-token"
  },
  "start_date": "2024-01-01T00:00:00Z",
  "records_limit": "50"
}
```

Authorize the OAuth client with the `https://www.googleapis.com/auth/tasks.readonly` scope. `auth_type: "AccessToken"` with an `access_token` is also available for short-lived syncs.

## Intercom source

The built-in Intercom source follows the upstream declarative connector and reads activity logs, admins, tags, teams, segments, companies, company and contact attributes, contacts, conversations, conversation parts, company segments, and tickets. It supports incremental syncs for the streams with update or creation timestamps, while configuration streams use full refresh. Company and conversation substreams preserve their parent checkpoints.

Provide an Intercom access token and the UTC timestamp from which timestamped streams should begin. The source also supports the Intercom OAuth flow through the control plane.

`intercom-source.json`:

```json
{
  "access_token": "intercom-access-token",
  "start_date": "2024-01-01T00:00:00Z",
  "lookback_window": 2,
  "activity_logs_time_step": 30,
  "num_workers": 10,
  "api_rate_limit": 9500
}
```

`activity_logs_time_step` sets activity-log request windows in days, `lookback_window` re-reads recent records, `num_workers` controls stream concurrency, and `api_rate_limit` sets the per-minute request budget. Use the access scopes for the streams selected in the connection.

## Asana source

The built-in Asana source follows the upstream declarative connector and discovers projects, tasks, sections, stories, workspaces, users, teams, portfolios, attachments, custom fields, tags, events, memberships, and organization exports. It supports OAuth or a personal access token, with configurable stream concurrency. Refreshed OAuth credentials are saved by the control plane.

`organization_export_ids` selects organization exports to sync. `num_workers` defaults to 10 and accepts values from 1 through 25.

`asana-source.json`:

```json
{
  "credentials": {
    "option_title": "PAT Credentials",
    "personal_access_token": "asana-personal-access-token"
  },
  "organization_export_ids": [],
  "num_workers": 10
}
```

See the [Airbyte Asana connector guide](https://docs.airbyte.com/integrations/sources/asana) for the OAuth setup and stream reference.

## Slack source

The built-in Slack source reads users, channels, channel members, channel messages, and threads. It supports OAuth and bot tokens, channel filters, private and archived channel options, channel joining, configurable message windows, and thread lookback.

`slack-source.json`:

```json
{
  "start_date": "2025-01-01T00:00:00Z",
  "credentials": {
    "option_title": "API Token Credentials",
    "api_token": "xoxb-your-bot-token"
  }
}
```

Use `Default OAuth2.0 authorization` credentials with `client_id`, `client_secret`, and `access_token` for OAuth. Configure the Slack scopes and channel membership for the streams you select. See the [Airbyte Slack connector guide](https://docs.airbyte.com/integrations/sources/slack) for setup and stream details.

## Notion source

The built-in Notion source syncs pages, users, data sources, comments, and nested blocks. It supports OAuth or a private integration token, incremental sync by last-edited time, paginated results, and recursive block retrieval.

`notion-source.json`:

```json
{
  "start_date": "2025-01-01T00:00:00.000Z",
  "credentials": {
    "auth_type": "token",
    "token": "secret_your-notion-integration-token"
  },
  "num_workers": 3
}
```

Share the Notion pages and data sources with the integration, and enable user access when syncing the users stream. See the [Airbyte Notion connector guide](https://docs.airbyte.com/integrations/sources/notion) for setup and stream details.

## Jira source

The built-in Jira source uses the upstream Jira connector manifest and includes 55 streams for projects, users, issues, boards, sprints, comments, worklogs, and related Jira metadata. It supports API token, service account, and OAuth 2.0 authentication.

`jira-source.json`:

```json
{
  "domain": "acme.atlassian.net",
  "credentials": {
    "auth_type": "API Token",
    "email": "you@example.com",
    "api_token": "your-jira-api-token"
  },
  "projects": ["PROJ"],
  "start_date": "2025-01-01T00:00:00Z"
}
```

Use an empty `projects` array to sync across all projects visible to the configured Jira account. See the [Airbyte Jira connector guide](https://docs.airbyte.com/integrations/sources/jira) for credential setup and stream details.

The `sprint_issues` stream requests each sprint with its matching story-point fields. Existing per-field checkpoints are merged using the earliest cursor for each sprint so the sync can resume safely.

## Airtable source

The built-in Airtable source follows the upstream declarative connector. It discovers accessible bases and tables, reads each table’s records with dynamic field schemas, and includes base collaborator metadata. Record streams support incremental sync with a 15-minute lookback. Choose a Personal Access Token or OAuth 2.0 credentials in `credentials.auth_method`; OAuth token rotations are saved by the control plane.

Set `add_base_id_to_stream_name` to `true` when multiple bases contain tables with the same name. `num_workers` controls concurrent streams and defaults to 5.

`airtable-source.json`:

```json
{
  "credentials": {
    "auth_method": "api_key",
    "api_key": "airtable-personal-access-token"
  },
  "num_workers": 5,
  "add_base_id_to_stream_name": false
}
```

Grant the token record-read, comment-read, and base-schema access scopes required by the streams you select.

## Build file-based sources

`FileBasedSource` combines a file reader with format parsers. The built-in local reader supports path globs, and `HttpsFileStreamReader` reads files from HTTPS URLs. CSV, JSON, JSON Lines, Avro, Excel, Excel Binary Workbook, fixed-width, Feather, YAML, and Parquet parsers infer stream schemas and checkpoint file changes during incremental syncs.

Install `parquet-typescript` for Parquet reads and writes. Set `reader_options.columns` to select the columns to fetch from remote storage. Parquet dates and timestamps use ISO strings, decimals keep their full precision as strings, and binary values use base64. A destination writes `_airbyte_meta` and `_airbyte_data` as VARIANT columns so nested fields round-trip as JSON. For LZO output, use a release with LZO write support.

Avro files and [Kafka Avro messages](#sync-kafka-topics) preserve signed 64-bit `long` values. Safe integers stay JSON numbers. Larger magnitudes use exact decimal strings, such as `"9007199254740993"`. Use `BigInt(row.id)` for integer arithmetic across both representations.

Schema discovery leaves the item type open for sampled empty arrays. It describes nested values up to 32 levels and leaves deeper values open.

Local reads verify file metadata before and after streaming. HTTPS reads use available ETags and modification times to verify downloads and byte ranges. If a file changes during a read, retry the sync to pick up its latest version.

S3 and Azure Blob reads use the listed ETag, and GCS reads select or verify the listed generation. SFTP reads check remote file metadata before and after streaming.

Incremental file syncs track fingerprints for the files in the current listing, including files that arrive with older modification times. Checkpoints are emitted every 100 completed files and at the end of a sync. Set `checkpoint_interval_files` to adjust the interval. Smaller intervals save progress more frequently, while larger intervals reduce the number of checkpoints written. An interrupted batch is read again on the next attempt.

Checkpoints also record the reader format, options, and explicit schema. Reset the stream after changing these settings or its delivery mode. File histories created before reader settings were recorded also require a reset. Raw-file checkpoints track the selected path and file-transfer settings.

The reader validates saved file histories before syncing. Reset the stream to start with a fresh history when a checkpoint needs repair.

URLs containing query parameters use a SHA-256 fragment in file metadata and history, keeping query values private while distinguishing files. A changed signed URL is read as a new file. Google Drive uses the file ID for its stable file URL.

For incremental HTTPS reads, provide a strong ETag or a reliable `Last-Modified` timestamp. With a weak ETag, the reader uses `Last-Modified` when available. The reader fetches files with uncertain versions on every sync, so append destinations can receive those records again. Custom readers can set `versionReliable: false` when metadata is an unreliable indicator of content changes.

When upgrading from a checkpoint with a time watermark, untracked files are read once and added to the file history. Files that leave the listing are removed from the history and are read again if they return.

Each stream selects files with either `urls` or `globs`. HTTPS and SFTP readers accept explicit URLs; local, Amazon S3, Google Cloud Storage, Azure Blob Storage, and Google Drive readers use globs.

```ts
import { FileBasedSource, LocalFileStreamReader } from 'airbyte-typescript/connectors/file-based';

export const source = new FileBasedSource({
  reader: new LocalFileStreamReader('./data'),
});
```

Configure one or more streams with a format and glob patterns. Built-in file parsers select matching extensions by default, including uppercase extensions, and infer gzip or ZIP compression from `.gz` and `.zip` suffixes. JSON files contain an array of object records; set `reader_options.items_path` to a dot-separated path when the array is nested in an object:

```json
{
  "streams": [
    {
      "name": "events",
      "format": "jsonl",
      "globs": ["events/**/*.jsonl"]
    }
  ]
}
```

Set `delivery_method.delivery_type` to `use_file_transfer` to copy each matched file's bytes directly through the sync. Directory structure is preserved by default; set `preserve_directory_structure` to `false` to place files by name only. The configured stream format identifies the stream, while raw transfer keeps file contents unchanged:

```json
{
  "delivery_method": {
    "delivery_type": "use_file_transfer",
    "preserve_directory_structure": true
  },
  "streams": [
    {
      "name": "archives",
      "format": "jsonl",
      "globs": ["incoming/**/*"]
    }
  ]
}
```

Compressed files use the same parser as their uncompressed format. For example, CSV streams match `.csv.gz` and `.csv.zip` files automatically. Set `reader_options.compression` to `none`, `gzip`, or `zip` to override suffix inference. ZIP archives use the first regular file by default; set `reader_options.zip_member` to select an exact archive path. Add an explicit `globs` pattern such as `**/*.zip` when the archive and its contents use different extensions. Set `reader_options.max_uncompressed_size_bytes` to cap decompressed data. The default permits unlimited decompressed size.

```json
{
  "streams": [
    {
      "name": "events",
      "format": "csv",
      "globs": ["events/**/*.csv.zip"],
      "reader_options": {
        "compression": "zip",
        "zip_member": "daily/events.csv",
        "max_uncompressed_size_bytes": 1073741824
      }
    }
  ]
}
```

### Read Arrow IPC files and streams

Install `arrow-typescript` alongside `airbyte-typescript`. Use `feather` for both Arrow IPC files and stored IPC streams, including exports from Daft and ClickHouse. The default patterns include `.feather`, `.arrow`, `.arrows`, `.arrowstream`, `.ipc` and the ClickHouse download names `result.Arrow` and `result.ArrowStream`.

```json
{
  "streams": [
    {
      "name": "orders",
      "format": "feather",
      "globs": ["incoming/*.arrows"],
      "reader_options": {
        "columns": ["id", "amount", "created", "embedding"],
        "timestamps": "iso8601"
      }
    }
  ]
}
```

The reader emits the selected columns in the requested order. Decimal values use scaled text, so `12345678901234567890` at scale 4 becomes `"1234567890123456.7890"`. Integers in JavaScript's safe range stay numeric and larger magnitudes use exact decimal strings. Timestamps default to numeric Unix milliseconds. Use `"iso8601"` for UTC text at the original precision, such as `"1969-12-31T23:59:59.999999Z"`.

Discovery uses the declared Arrow fields, including nested lists and structs, even when a stream is empty. With an Arrow driver that exposes `openIPCStream`, discovery stops after the schema and syncs read one batch at a time. Drivers with `openIPCFileAsync` can read selected buffers directly from range-capable storage. Earlier drivers use buffered reads. The reader completes a stored stream after verifying its end marker and reaching the end of the input. Each completed file advances the file history.

### Read OpenDAL snapshots

Pass a saved object receipt and an optional modification time to the file reader. Each entry identifies one path and one revision. The reader uses the revision in the file checkpoint and opens the bytes on demand. The same reader supports streaming and projected range reads.

```ts
import { FileBasedSource, snapshotFileReader } from 'airbyte-typescript/connectors/file-based';
import { Operator } from 'opendal-typescript';

const storage = new Operator('memory');
const path = 'incoming/orders.jsonl';
const metadata = await storage.write(path, '{"id":7}\n');
const snapshot = storage.snapshot(path, metadata);
const reader = snapshotFileReader(storage, [{ snapshot }]);
const source = new FileBasedSource({ reader });
const catalog = await source.discover({
  streams: [{ name: 'orders', format: 'jsonl', globs: ['incoming/*.jsonl'] }],
});
```

Store the complete entry as JSON for another worker using the same storage root. Keep the optional `modifiedAt` value consistent across retries because it participates in the file fingerprint. Airbyte reads entries by modification time and then by URI. For an ordered feed with a shared timestamp, pad numeric offsets in the object paths to a fixed width. Keep the revision available until the destination saves its checkpoint. For a versioned store, use the version returned by the write. A conditional store checks the recorded ETag when opening the object.

### Read fixed-width text

Fixed-width text files use the `fwf` format. Their column spans can be inferred from sample rows or set with zero-based, half-open `reader_options.colspecs`. Use `reader_options.widths` for consecutive columns.

```json
{
  "streams": [
    {
      "name": "balances",
      "format": "fwf",
      "globs": ["balances/*.txt"],
      "reader_options": {
        "colspecs": [[0, 12], [12, 24]],
        "header": 0
      }
    }
  ]
}
```

For HTTPS files, create the source with the HTTPS reader and configure each stream with explicit URLs. An optional `user_agent` value is sent with metadata and file requests:

```ts
import { FileBasedSource, HttpsFileStreamReader } from 'airbyte-typescript/connectors/file-based';

export const source = new FileBasedSource({ reader: new HttpsFileStreamReader() });
```

```json
{
  "user_agent": "my-airbyte-source/1.0",
  "streams": [
    {
      "name": "events",
      "format": "jsonl",
      "urls": ["https://example.com/exports/events.jsonl"]
    }
  ]
}
```

For Amazon S3, use `S3FileSource` to list objects under a bucket and optional prefix, then select each stream's files with `globs`:

```ts
import { S3FileSource } from 'airbyte-typescript/connectors/s3-file';

export const source = new S3FileSource();
```

The default authentication uses the AWS SDK credential chain, including environment credentials, shared profiles, and workload roles. Set `authentication.type` to `access_key` for static or temporary credentials, or to `anonymous` for a public bucket. A custom S3-compatible endpoint and `force_path_style` are also available:

```json
{
  "bucket": "my-data-bucket",
  "region": "us-east-1",
  "prefix": "exports/",
  "authentication": {
    "type": "access_key",
    "access_key_id": "<access-key-id>",
    "secret_access_key": "<secret-access-key>"
  },
  "streams": [
    {
      "name": "events",
      "format": "jsonl",
      "globs": ["**/*.jsonl"]
    }
  ]
}
```

## Amazon S3 source

The built-in `s3` source accepts Airbyte's stream configuration, reads CSV, JSON Lines, Avro, and Parquet objects, and tracks file changes for incremental syncs. It accepts IAM user credentials, an IAM role, or the AWS SDK credential chain. File patterns can include `**` to match objects throughout a bucket:

```ts
import { S3Source } from 'airbyte-typescript/connectors/s3-source';

export const source = new S3Source();
```

```json
{
  "bucket": "my-data-bucket",
  "credentials": {
    "auth_type": "iam_user",
    "aws_access_key_id": "<access-key-id>",
    "aws_secret_access_key": "<secret-access-key>"
  },
  "region_name": "us-east-1",
  "streams": [
    {
      "name": "events",
      "format": { "filetype": "jsonl" },
      "globs": ["events/**/*.jsonl"]
    }
  ]
}
```

For CSV, `format` can include a delimiter, encoding, quote and escape characters, null and boolean values, and header settings. S3-compatible endpoints can be set with `endpoint`; `start_date` limits the source to objects modified at or after the supplied timestamp.

To copy objects as raw files, set `delivery_method.delivery_type` to `use_file_transfer`. Directory structure is preserved by default; set `preserve_directory_structure` to `false` to place files by name only:

```json
{
  "bucket": "my-data-bucket",
  "credentials": { "auth_type": "default_credentials" },
  "delivery_method": {
    "delivery_type": "use_file_transfer",
    "preserve_directory_structure": true
  },
  "streams": [
    {
      "name": "events",
      "format": "jsonl",
      "globs": ["events/**/*.jsonl"]
    }
  ]
}
```

For Amazon S3 output, use `S3Destination` to write each configured stream to its own object path. It supports CSV, JSON Lines, Avro, and Parquet, with append and overwrite sync modes and format-specific compression codecs:

```ts
import { S3Destination } from 'airbyte-typescript/connectors/s3';

export const destination = new S3Destination();
```

The destination uses the AWS SDK credential chain by default, including environment credentials, shared profiles, and workload roles. Set `authentication.type` to `access_key` for static or temporary credentials. A custom S3-compatible endpoint and `force_path_style` are also available. All formats support uncompressed output. CSV and JSON Lines also support gzip. Avro supports deflate, bzip2, xz, Zstandard and Snappy. Parquet supports Snappy, gzip, Brotli, LZO, LZ4, raw LZ4 and Zstandard. CSV and JSON Lines use gzip by default, Avro uses deflate, and Parquet is uncompressed by default.

When a source emits file references, S3 stores each staged binary under its stream path and sync UUID, followed by the source-relative file path. The selected file metadata is written through the configured record format.

S3 and GCS filename templates include `{part_number}` to distinguish files within a sync. The default also includes `{sync_uuid}` to distinguish syncs. Overwrite mode removes previously listed files belonging to the stream after the new files have been written.

```json
{
  "bucket": "my-data-bucket",
  "region": "us-east-1",
  "prefix": "exports/",
  "format": "parquet",
  "authentication": { "type": "default" }
}
```

For Google Cloud Storage output, use `GcsDestination` to write each configured stream to its own object path. It supports CSV, JSON Lines, Avro, and Parquet, append and overwrite sync modes, and the same path, filename, compression, and generation settings as the S3 destination:

```ts
import { GcsDestination } from 'airbyte-typescript/connectors/gcs';

export const destination = new GcsDestination();
```

The default authentication uses Google Application Default Credentials, including workload identity and attached service accounts. Set `authentication.type` to `service_account` with the service-account JSON string for explicit credentials. Set `user_project` for requester-pays buckets.

```json
{
  "bucket": "my-data-bucket",
  "prefix": "exports/",
  "format": "parquet",
  "authentication": { "type": "default" }
}
```

Use the built-in destination directly from the CLI:

```sh
airbyte sync --source jsonl-file --source-config source.json \\
  --destination gcs --destination-config gcs-destination.json \\
  --state .airbyte-state.json
```

For Azure Blob Storage output, use `AzureBlobDestination` to write each configured stream into its own container path. It supports CSV, JSON Lines, Avro, and Parquet with append and overwrite sync modes:

```ts
import { AzureBlobDestination } from 'airbyte-typescript/connectors/azure-blob';

export const destination = new AzureBlobDestination();
```

Configure the storage account, an existing container, and either a shared key or a SAS token with list, write, and delete permissions. The endpoint can point to an Azure-compatible Blob service:

```json
{
  "storage_account": "mystorageaccount",
  "container": "exports",
  "prefix": "daily/",
  "format": "parquet",
  "authentication": {
    "type": "shared_key",
    "shared_key": "<storage-account-key>"
  }
}
```

Use `azure-blob` as the destination name in CLI syncs.

For SFTP output, use `SftpDestination` to write each configured stream into its own remote directory. It supports CSV, JSON Lines, Avro, and Parquet with append and overwrite sync modes. Password authentication, OpenSSH private keys, SSH agent authentication, and optional SHA-256 host-key pinning are available:

```ts
import { SftpDestination } from 'airbyte-typescript/connectors/sftp';

export const destination = new SftpDestination();
```

Configure the server account and remote root directory. CSV and JSON Lines use gzip by default; Avro uses deflate and Parquet is uncompressed by default.

```json
{
  "host": "files.example.com",
  "user": "airbyte",
  "destination_path": "/exports",
  "private_key": "<openssh-private-key>",
  "host_key_fingerprint": "SHA256:<server-fingerprint>",
  "format": "parquet"
}
```

Use `sftp` as the destination name in CLI syncs.

For Amazon Redshift input, use `RedshiftSource` to discover accessible tables and views in selected schemas. Configure a cursor for any stream that should support incremental reads:

```ts
import { RedshiftSource } from 'airbyte-typescript/connectors/redshift-source';

export const source = new RedshiftSource();
```

```json
{
  "host": "cluster.example.us-east-1.redshift.amazonaws.com",
  "port": 5439,
  "database": "analytics",
  "username": "airbyte",
  "password": "<redshift-password>",
  "schemas": ["public"],
  "cursor_fields": {
    "public.events": "updated_at"
  }
}
```

Each cursor is checkpointed per stream. Configure `ssl_mode` as `require`, `verify-ca`, or `verify-full`; TLS is used for every database connection. Use `redshift` as the source name in CLI syncs.

Catalog streams retain schema and table names separately. When names contain dots and a `schema.table` entry matches multiple streams, narrow `schemas` or select streams in the catalog.

For Amazon Redshift output, use `RedshiftDestination` to load typed stream columns with append, overwrite, or append-dedup sync modes:

```ts
import { RedshiftDestination } from 'airbyte-typescript/connectors/redshift';

export const destination = new RedshiftDestination();
```

Configure a Redshift endpoint and a staging bucket with credentials that can upload objects and load them from the Redshift cluster. The destination writes gzip-compressed JSON Lines files to S3, loads them with Redshift `COPY`, and removes staged objects after successful loads by default. Set `purge_staging_files` to `false` to retain them. Database connections use TLS; a bastion host is available through `tunnel_method`. Use `redshift` as the destination name in CLI syncs.

Append-dedup applies records in input order using the configured or source-defined primary key. CDC streams can include `_ab_cdc_deleted_at` for deletes and `_ab_cdc_truncate` for truncation. Partial updates preserve omitted fields and apply explicit nulls. Full-refresh append-dedup publishes the resulting rows as a replacement table.

```json
{
  "host": "cluster.example.us-east-1.redshift.amazonaws.com",
  "port": 5439,
  "database": "analytics",
  "username": "airbyte",
  "password": "<redshift-password>",
  "default_schema": "public",
  "s3_bucket": "airbyte-staging",
  "s3_region": "us-east-1",
  "s3_access_key_id": "<aws-access-key-id>",
  "s3_secret_access_key": "<aws-secret-access-key>",
  "s3_bucket_path": "redshift-loads"
}
```

## Sync ClickHouse

Use `ClickHouseSource` to discover tables in a database and stream full-refresh or cursor-based incremental reads over ClickHouse's HTTP interface:

```ts
import { ClickHouseSource } from 'airbyte-typescript/connectors/clickhouse';

export const source = new ClickHouseSource();
```

```json
{
  "host": "clickhouse.example.com",
  "protocol": "https",
  "port": 8443,
  "database": "analytics",
  "username": "airbyte_reader",
  "password": "<clickhouse-password>",
  "cursor_fields": {
    "events": "updated_at"
  }
}
```

The destination creates typed tables and supports append, overwrite, and append-dedup syncs. Append-dedup uses `ReplacingMergeTree`; queries that need immediate deduplicated results can use `FINAL`:

```ts
import { ClickHouseDestination } from 'airbyte-typescript/connectors/clickhouse';

export const destination = new ClickHouseDestination();
```

```json
{
  "host": "clickhouse.example.com",
  "protocol": "https",
  "port": 8443,
  "database": "analytics",
  "username": "airbyte_writer",
  "password": "<clickhouse-password>",
  "write_batch_size": 1000
}
```

ClickHouse decimal values are emitted as strings to preserve their precision. Incremental cursors support timezone-qualified `DateTime` and `DateTime64` columns and replay the saved boundary on the next sync.

Set `protocol` to `http` and configure the server's HTTP port (commonly `8123`) for self-managed HTTP access. HTTPS certificate verification is enabled by default; provide `ssl_ca_certificate` when the server uses a private certificate authority. Use `clickhouse` as the source or destination name in CLI syncs.

The destination supports append, overwrite, and append-dedup. Append-dedup uses the configured primary key or the source-defined primary key and stores changes in a `ReplacingMergeTree` table with version and deletion columns. Read the current rows with `SELECT * FROM database.table FINAL` to apply replacements and deletions. CDC truncate markers clear the table, and refresh generations remove rows older than the configured minimum generation. Partial updates retain previously stored fields, while explicit nulls replace them.

Full-refresh append-dedup builds a replacement table before publishing it. Existing append-dedup tables using the earlier version-only engine can be recreated with a full refresh. Use one writer per destination table so version ordering remains consistent across syncs.

ClickHouse publishes overwrite tables after loading all staged records and acknowledges state after publication. If a rename fails, the destination attempts to restore earlier tables. When recovery needs attention, the error identifies the tables to inspect and retains the staging tables. A warning identifies any backup that needs cleanup after a successful publication. Tables are published sequentially, so readers can observe intermediate versions during publication.

For self-managed clusters, set `use_replicated_engines` to `true` to distribute table data across replicas. Set `cluster_name` to apply database and table DDL across an Atomic database cluster. A database using ClickHouse's `Replicated` engine propagates its DDL through database replication, so `cluster_name` can stay empty for that topology.

```json
{
  "use_replicated_engines": true,
  "cluster_name": "analytics_cluster"
}
```

For a private network, add the shared `tunnel_method` settings to either connector. SSH key and password authentication are supported, with an optional bastion host-key fingerprint:

```json
{
  "tunnel_method": {
    "tunnel_method": "SSH_KEY_AUTH",
    "tunnel_host": "bastion.example.com",
    "tunnel_port": 22,
    "tunnel_user": "airbyte",
    "ssh_key": "<private-key>"
  }
}
```

## Sync Databricks Lakehouse

Use `DatabricksDestination` to load typed Delta tables in Unity Catalog. Namespaces map to schemas; the configured `database` is the catalog. The destination stages bounded JSON Lines batches in a Unity Catalog volume, then loads them with `COPY INTO`. Append-dedup uses the configured primary key and Delta `MERGE`; overwrite swaps the completed stage into the target table.

Append-dedup applies CDC delete and truncate markers in arrival order. Partial updates preserve omitted fields and apply explicit nulls. Full-refresh append-dedup publishes the latest values per key as a replacement table. Configured generation IDs are stored in `_airbyte_generation_id`, and minimum generation IDs remove older rows. Use Databricks SQL or Runtime 12.2 LTS or later for [Delta MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into) generation cleanup.

```ts
import { DatabricksDestination } from 'airbyte-typescript/connectors/databricks';

export const destination = new DatabricksDestination();
```

Configure the SQL warehouse hostname and HTTP path, catalog, and either a personal access token or service-principal OAuth credentials:

```json
{
  "hostname": "adb-1234567890123456.7.azuredatabricks.net",
  "port": "443",
  "http_path": "/sql/1.0/warehouses/abc123",
  "database": "analytics",
  "schema": "default",
  "authentication": {
    "auth_type": "OAuth2.0",
    "client_id": "<service-principal-client-id>",
    "client_secret": "<service-principal-client-secret>"
  },
  "write_batch_size": 1000,
  "purge_staging_data": true
}
```

OAuth service-principal authentication is recommended. Personal access token authentication uses `authentication.auth_type: "Personal Access Token"` and `authentication.personal_access_token`. Databricks requires Unity Catalog permissions to create schemas, tables, and volumes. Objects and arrays are stored as JSON strings. Use `databricks` as the destination name in CLI and control-plane connections.

For Google Cloud Storage, use `GcsFileSource` to list objects under a bucket and optional prefix, then select files with stream `globs`:

```ts
import { GcsFileSource } from 'airbyte-typescript/connectors/gcs-file';

export const source = new GcsFileSource();
```

The default authentication uses Google Application Default Credentials, including workload identity and attached service accounts. Set `authentication.type` to `service_account` with the service-account JSON string for explicit credentials, or to `anonymous` for a public bucket. Set `user_project` for requester-pays buckets.

```json
{
  "bucket": "my-data-bucket",
  "prefix": "exports/",
  "authentication": { "type": "default" },
  "streams": [
    {
      "name": "events",
      "format": "parquet",
      "globs": ["**/*.parquet"]
    }
  ]
}
```

For Azure Blob Storage, use `AzureBlobFileSource` and provide the storage account and container. Public containers use anonymous access by default; private containers support a shared key or SAS token:

```ts
import { AzureBlobFileSource } from 'airbyte-typescript/connectors/azure-blob-file';

export const source = new AzureBlobFileSource();
```

```json
{
  "storage_account": "mystorageaccount",
  "container": "exports",
  "prefix": "daily/",
  "authentication": {
    "type": "shared_key",
    "shared_key": "<storage-account-key>"
  },
  "streams": [
    {
      "name": "events",
      "format": "csv",
      "globs": ["**/*.csv"]
    }
  ]
}
```


For SFTP, create an SftpFileSource. The provider uses a host, account, and port 22 by default. Set a password or provide an OpenSSH private key; encrypted keys accept a private-key passphrase. Set a SHA-256 host-key fingerprint to pin the server identity. A stream can supply explicit sftp://, ssh://, or scp:// URLs, or scan the configured remote root directory using globs. Each file is streamed through the parser selected by the stream format.

For an array nested in a JSON object, set its path in `reader_options`:

```json
{
  "streams": [
    {
      "name": "orders",
      "format": "json",
      "reader_options": { "items_path": "data.records" }
    }
  ]
}
```

CSV streams accept `delimiter`, `encoding`, `has_header`, `column_names`, and `null_values` under `reader_options`. JSON streams accept `encoding` and `items_path`. Implement `FileBasedStreamReader` to add storage providers. Add a `FileBasedParser` to extend the built-in formats; custom parsers can set `defaultGlobs` or require explicit file locations. Set `checkpointVersion` when a parser changes how it interprets existing files. Records include `_ab_source_file_url` and `_ab_source_file_last_modified` metadata fields.

Excel streams read `.xls`, `.xlsx`, and `.xlsm` workbooks; use `format: "excel_binary"` for `.xlsb` workbooks. Each stream reads the first worksheet by default. Set `reader_options.sheet_name` to a worksheet name or zero-based index, `header` to choose the header row (default `0`), and `skip_rows` to skip leading rows. Set `header` to `null` to treat every row as data, and provide `names` to assign column names. Set `reader_options.columns` to select a subset of columns. Date cells are emitted as ISO 8601 strings.

Parquet streams use row-group reads and byte-range requests where the file reader supports them. Set `reader_options.columns` to select a subset of columns; supported compression codecs are decoded through the bundled Parquet compressors.

YAML files can contain a record object, an array of records, or multiple YAML documents. Set `reader_options.items_path` to a dot-separated path when the records are nested in an object.

## Sync SQLite databases

SQLite discovery includes generated columns and exposes user tables and virtual tables as streams. Primary keys are advertised when SQLite guarantees non-null values for every key column. Use separate persistent database files for the source, destination, and CLI checkpoint.

Untyped and `ANY` columns and numeric declarations such as `NUMERIC`, `NUMBER` and `DECIMAL` advertise both numbers and strings. SQLite destinations use untyped columns or `ANY` columns in `STRICT` tables. Fractions stay numeric, and large integers such as `9007199254740993` keep their exact digits as text. Staged refreshes publish new columns and key indexes with the refreshed data.

For JSONL and other open schemas, SQLite keeps numbers and text distinct across rows and restarts. For example, `12` stays numeric and `"00012"` keeps its leading zeros. Existing typed columns accept compatible values. If a sync identifies a column that would change a value’s type, use an untyped column or `ANY` in a `STRICT` table, or rebuild from the original input with a full refresh and `overwrite`.

When upgrading a stream with numeric declarations, rediscover the source and refresh the configured catalog. For an older `REAL` or `TEXT` target, back up the table and run a full refresh with `overwrite` or `append_dedup` to rebuild it from the original source. Verify the row count and key values, then resume incremental syncs.

For staged append-dedup refreshes, SQLite, PostgreSQL, and MySQL preserve existing values for fields omitted from an update. An explicit `null` updates the field to null. SQLite and PostgreSQL publish newly discovered fields with the refreshed data.

SQLite integers within JavaScript's safe integer range are emitted as numbers. Larger integers are emitted as decimal strings to preserve their exact values. Integer columns advertise both types in the stream schema, and incremental checkpoints retain the exact integer cursor.

PostgreSQL and DuckDB incremental cursors require finite numeric and temporal values. If a cursor contains `NaN` or infinity, choose a finite cursor field and reset the stream. Text cursor fields can contain these words.

The built-in SQLite source discovers tables as full-refresh streams. Add a `cursor_fields` entry for a table to enable incremental syncs on that column. Other tables keep full-refresh syncs. Cursor values can be strings or finite numbers. The source saves each stream's latest cursor after reading the table and includes the saved boundary on the next run, covering rows that share a cursor value. SQL sources validate NULL cursor values during incremental reads, including resumed reads, and report the affected field so it can be corrected. The SQLite destination creates typed columns from each stream schema and supports append, overwrite, and append-dedup modes. Append-dedup uses the configured or source-defined primary key to upsert current records. Full-refresh append-dedup stages a replacement table before publishing it, and CDC tombstones and truncate markers update the current row set. Select `append_dedup` in the configured catalog passed with `--catalog`, or choose the corresponding stream mode in the control plane. Set `table_names` on the source to select tables; omit it to discover every user table.

SQLite cursor columns must use a consistent storage type across rows. Integers and real numbers can be used together. On resume, the source checks the range below the saved cursor for incompatible or non-finite values. Choose a consistent, finite cursor and reset the stream if the check reports a problem.

`sqlite-source.json`:

```json
{
  "path": "input.db",
  "table_names": ["customers"],
  "cursor_fields": {"customers": "updated_at"}
}
```

`sqlite-destination.json`:

```json
{
  "path": "output.db",
  "write_batch_size": 500
}
```

Run the database-to-database sync with the standard CLI:

```sh
airbyte sync --source sqlite --source-config sqlite-source.json \
  --destination sqlite --destination-config sqlite-destination.json \
  --state .airbyte-state.json
```

SQLite columns follow each stream's JSON schema. Strings, integers, numbers, and booleans use SQLite column types; nested objects and arrays are stored as JSON text. Destination tables use the stream name, or `namespace__stream` for namespaced streams, and `destination_object_name` can select a table name directly.

## Read DuckDB tables and views

Install the connector driver alongside `airbyte-typescript` with `npm install @duckdb/node-api`.

DuckDB BLOB values are emitted as base64 strings. The stream schema marks BLOB columns with `contentEncoding: base64`.

Use `schema.table` or `"schema"."table"` in `table_names` and `cursor_fields` when a table name occurs in multiple schemas. Quoted names also identify schemas and tables containing dots.

The built-in DuckDB source discovers tables and views across user schemas and exposes each database schema as the stream namespace. Set `schema` to focus discovery on one schema, or `table_names` to select tables and views by name. Add a `cursor_fields` entry to enable incremental sync for a table; use `schema.table` keys when a database contains the same table name in multiple schemas. Cursor values can be strings or finite numbers, and the source saves each stream's latest cursor in Airbyte state.

`duckdb-source.json`:

```json
{
  "path": "analytics.duckdb",
  "table_names": ["customers"],
  "cursor_fields": {"main.customers": "updated_at"}
}
```

Set `path` to a MotherDuck URI such as `md:analytics` to read a hosted database, and provide `motherduck_api_key` as a secret in the source configuration. Local database files are opened in read-only mode.

## Write records to DuckDB

Install the connector driver alongside `airbyte-typescript` with `npm install @duckdb/node-api`.

The built-in DuckDB destination writes Airbyte raw-record tables to a local database file or MotherDuck. Each stream uses an `_airbyte_raw_<stream>` table with `_airbyte_ab_id`, `_airbyte_emitted_at`, and `_airbyte_data` columns. The stored JSON follows the configured stream schema, including its additional-property settings. Stream namespaces map to DuckDB schemas. Unqualified streams use the configured default schema, `main`. Append and overwrite sync modes are supported. Mixed syncs publish staged records in one transaction and preserve existing append tables and their indexes. Write batches are committed before state checkpoints are forwarded.

`duckdb-destination.json`:

```json
{
  "destination_path": "analytics.duckdb",
  "schema": "main",
  "write_batch_size": 500
}
```

Set `destination_path` to a MotherDuck URI such as `md:analytics` to write to a hosted database, and provide `motherduck_api_key` as a secret in the destination configuration. Destination catalog discovery lists compatible raw tables in the configured schema and offers append and overwrite operations. The selected object name is used by write and clear jobs. The `duckdb` destination is available through the CLI, control plane, and connector package export.

## Sync DynamoDB tables

The built-in DynamoDB source discovers tables and samples items to infer nested schemas. It reads paginated full-refresh scans and supports cursor-based incremental scans when a stream selects one top-level string or number cursor field. Attributes absent from an item appear as null. Each incremental scan includes records with absent or NULL cursor attributes and leaves the cursor unchanged for those records. Each scan includes the saved cursor boundary, and a change in the cursor's DynamoDB type is reported for correction. Scan checkpoints preserve the DynamoDB continuation key, and the cursor advances after the full table scan completes. The stream's source-defined primary key is the table's partition key. DynamoDB numbers are emitted as strings with Airbyte integer or number types to preserve precision. Authentication uses configured AWS access keys, with optional session tokens and STS role assumption. Set `endpoint` to connect to DynamoDB Local, a VPC endpoint, or another DynamoDB-compatible endpoint.

`dynamodb-source.json`:

~~~json
{
  "region": "us-east-1",
  "credentials": {
    "auth_type": "User",
    "access_key_id": "<aws-access-key-id>",
    "secret_access_key": "<aws-secret-access-key>"
  },
  "discover_sample_size": 1000,
  "checkpoint_target_interval_seconds": 300
}
~~~

For cross-account access, set `credentials.auth_type` to `AssumeRole` and provide `role_arn`; add `external_id` when required by the role trust policy. Incremental streams select their cursor field in the configured catalog, and the cursor must contain DynamoDB string or number values.

## Write streams to DynamoDB

The built-in DynamoDB destination creates one table per configured stream. Table names combine the configured prefix, optional stream namespace, and stream name. Each item stores the Airbyte record ID, emitted timestamp, extracted data, and sync timestamp. New tables use on-demand billing and a string `_airbyte_ab_id` partition key with a numeric `sync_time` sort key. Writes use batches of up to 25 records and retry unprocessed items with backoff. Append and overwrite sync modes are supported. Overwrite stages records in temporary local storage until the source finishes and releases checkpoints after all streams finish.

The default `overwrite_strategy` is `preserve_table`. It retains existing table settings, indexes, and streams while replacing the table's items. Existing tables must use the destination's key schema. The strategy scans and deletes existing items, so the AWS identity needs `dynamodb:Scan` and `dynamodb:BatchWriteItem` access. Give the sync exclusive write access to the target during publication and reset.

Set `overwrite_strategy` to `replace_table` to recreate each table with the destination's default settings. Recreating a table removes its existing indexes and stream. Publication is sequential and can leave a partial replacement if interrupted. A full-refresh retry rebuilds the affected tables. Append streams in a retried mixed run can replay records.

Overwrite staging uses the operating system's temporary directory for records and existing item keys. Set `TMPDIR` to trusted storage with enough space for the complete overwrite.

The destination validates DynamoDB number ranges, attribute names, nesting, and stored item sizes as records arrive. It also checks the combined size of items and local secondary index entries before overwrite publication begins.

`dynamodb-destination.json`:

```json
{
  "access_key_id": "<aws-access-key-id>",
  "secret_access_key": "<aws-secret-access-key>",
  "dynamodb_region": "us-east-1",
  "dynamodb_table_name_prefix": "airbyte",
  "dynamodb_endpoint": "http://localhost:8000"
}
```

Set `dynamodb_endpoint` when connecting to DynamoDB Local or another compatible endpoint. Destination connection checks create, write to, and remove a temporary table, so the AWS identity needs table create, describe, delete, put, and batch-write permissions for the configured prefix.

## Sync PostgreSQL databases

PostgreSQL append-dedup requires unique, non-null keys in an existing destination table. If duplicates are present, resolve them before syncing. The destination preserves the existing rows while reporting the conflict.

During a staged refresh, an update keeps omitted fields and applies explicit nulls. A delete followed by an insert for the same key starts a fresh row. PostgreSQL applies destination defaults to omitted fields on each new row, even when another row supplies those fields. Grant the destination role `TEMPORARY` on the database for staged CDC deletes. The destination publishes the changes together before acknowledging the checkpoint.

The destination checks schema, table, and column names against the server's identifier byte limit before using them. Give each stream a distinct destination schema and table name.

For source tables or schemas containing dots, use quoted names such as `"sales.region"."orders"` in `table_names` and `cursor_fields`. Ordinary `schema.table` names remain supported when they identify one stream.

The built-in PostgreSQL source discovers readable tables and views in user schemas. Add `cursor_fields` entries using `schema.table` keys to enable cursor-based incremental syncs; those streams save state after each checkpoint batch and include the saved cursor boundary on the next run. Cursor values can be strings or finite numbers. Set `replication_method.method` to `Xmin` for cursorless incremental syncs of tables, partitioned tables, and materialized views. Xmin tracks inserted and updated rows with PostgreSQL's built-in row transaction ID and scans each table during an incremental run. It checkpoints against the oldest active transaction and detects transaction ID wraparound; switch to CDC or reset and resync the stream to establish a fresh boundary. Choose CDC when delete events are required or for very large tables. CDC uses PostgreSQL 14 or later logical replication for tables with primary keys in the configured publication and `REPLICA IDENTITY DEFAULT` or `FULL`. CDC starts with a consistent snapshot, then reads committed changes through a bounded WAL position and checkpoints at transaction boundaries. CDC streams include `_ab_cdc_lsn`, `_ab_cdc_updated_at`, `_ab_cdc_deleted_at`, and `_ab_cdc_truncate`; the PostgreSQL `append_dedup` destination applies row deletes by primary key and table truncations. Partial CDC updates retain the existing values of omitted columns and require a destination row for the primary key. Reset the source state and run a new snapshot to restore missing rows. The destination writes schema-typed tables with append, overwrite, or append-dedup mode, stores nested values as JSONB, and adds new columns as streams evolve. Append-dedup uses the configured `primary_key`, or the source-defined primary key when none is configured, to upsert records. Full refreshes prepare a replacement table before swapping it in, and refresh generations remove earlier rows after the refreshed data is committed.

PostgreSQL temporal cursors retain the database's microsecond precision and use ISO date formatting. Existing UTC-formatted checkpoints for dates and timezone-free timestamps replay from 48 hours before the saved UTC value to cover earlier runtime time zones. Append-dedup can consolidate replayed rows using the stream's primary key.

Source records preserve PostgreSQL's temporal precision in standard, Xmin, and CDC syncs. Dates use `YYYY-MM-DD`, timezone-free timestamps use `YYYY-MM-DDTHH:mm:ss`, and timestamps with a time zone use UTC with a `Z` suffix. Fractional seconds are retained when present. Arrays and domains use the same formats, and PostgreSQL's `infinity` and `-infinity` values remain strings. Source sessions use UTC and ISO date formatting, including when evaluating views. Consumers that previously received UTC timestamps for dates or timezone-free timestamps can use the new formats directly.

JSON and JSONB values, including arrays and domains, are checked for numeric precision in standard, Xmin, and CDC syncs. Store high-precision values as JSON strings to retain them in records.

`postgres-source.json`:

```json
{
  "host": "localhost",
  "port": 5432,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "schemas": ["public"],
  "cursor_fields": {"public.customers": "updated_at"}
}
```

For cursorless incremental replication, select PostgreSQL's `xmin` system column with `replication_method.method` set to `Xmin`:

```json
{
  "host": "localhost",
  "port": 5432,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "schemas": ["public"],
  "replication_method": { "method": "Xmin" }
}
```

For CDC, configure PostgreSQL with `wal_level=logical` and grant the source user the `REPLICATION` attribute and unfiltered `SELECT` access to the tables. Create a dedicated `pgoutput` replication slot and a publication containing every row and column of tables with non-deferrable primary keys. Enable inserts, updates, deletes, and truncates. Use one slot for each source configuration. Stored generated columns require PostgreSQL 18 and publication of those columns. Refresh the source schema after changing a table identity, primary key, or column type. The reader uses `pg_logical_emit_message` to mark the end of each bounded read. Grant the source user execute permission on the text overload when needed.

```sql
ALTER ROLE airbyte_reader WITH REPLICATION;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, text) TO airbyte_reader;
SELECT * FROM pg_create_logical_replication_slot('airbyte_slot', 'pgoutput');
CREATE PUBLICATION airbyte_publication FOR TABLE public.customers, public.orders
  WITH (publish = 'insert, update, delete, truncate');
```

The replication slot advances to the saved checkpoint when the next sync starts. Monitor WAL retention for the slot between syncs.

`postgres-cdc-source.json`:

```json
{
  "host": "localhost",
  "port": 5432,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "schemas": ["public"],
  "replication_method": {
    "method": "CDC",
    "replication_slot": "airbyte_slot",
    "publication": "airbyte_publication"
  }
}
```

Run PostgreSQL CDC with the same CLI command shown below, selecting `append_dedup` at the destination to maintain the current row set and apply source deletes.

`postgres-destination.json`:

```json
{
  "host": "localhost",
  "port": 5432,
  "database": "warehouse",
  "username": "airbyte_writer",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "default_schema": "public",
  "write_batch_size": 500
}
```

Use `ssl_mode` values `require`, `verify-ca`, or `verify-full` for encrypted connections; `ssl_ca_certificate` accepts a PEM certificate. The default is `require`. Large `bigint` and `numeric` values are represented as strings so their precision is retained in JSON.

Run a PostgreSQL-to-PostgreSQL sync with the standard CLI:

```sh
airbyte sync --source postgres --source-config postgres-source.json \
  --destination postgres --destination-config postgres-destination.json \
  --state .airbyte-state.json
```

## Sync MySQL databases

For MySQL `append_dedup`, declare `_ab_cdc_deleted_at` in the stream schema to enable CDC deletes and truncates. Declare `_ab_cdc_truncate` by itself to enable truncation alone. Open streams store other fields as ordinary data, including marker names outside the enabled set.

Partial updates preserve omitted values. After a delete, a new row with the same key starts fresh. A truncate clears earlier rows and keeps records that follow it. Staged refreshes publish these changes together with the refreshed rows. Grant the destination `CREATE TEMPORARY TABLES` on the destination database for staged CDC deletes.

The MySQL CDC source emits truncate markers for standard `TRUNCATE [TABLE]` statements. Start a new snapshot when the source reports an ambiguous target.

The built-in MySQL source discovers tables and views in the configured database. Add `cursor_fields` entries keyed by table name to enable cursor-based incremental reads; checkpoints include the latest cursor and resume from that boundary on the next run. Set `replication_method` to `CDC` for binlog-based incremental reads. CDC takes a consistent snapshot on its first incremental sync, then reads committed changes through a bounded binlog position and resumes from global checkpoints. CDC streams include `_ab_cdc_log_file`, `_ab_cdc_log_pos`, and `_ab_cdc_updated_at`; deletes include `_ab_cdc_deleted_at`. The MySQL `append_dedup` destination applies delete markers by primary key, while append mode keeps the CDC change records. Large integer and decimal values are emitted as strings to preserve their precision. The destination creates typed tables, supports append, overwrite, and append-dedup, and maps source namespaces to destination databases while using the configured database as the default.

MySQL overwrite streams publish together through one table rename. Existing targets use InnoDB for atomic publication. MySQL 8 provides atomic DDL for InnoDB tables. If backup cleanup needs attention, the sync emits a warning with the backup table name.

For CDC, enable MySQL binary logging with `log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, and `binlog_row_metadata=FULL`. Grant the source account `SELECT`, `RELOAD`, `REPLICATION SLAVE` (or `REPLICATION REPLICA`), and `REPLICATION CLIENT`. A non-zero MySQL `server_id` is required. Set `cdc_server_id` to choose the replication client ID, or let the source generate one for each sync. Use `binlog_transaction_compression=OFF` and complete JSON row images. Incremental tables use InnoDB and have a primary key.

MySQL replication preserves column names such as `__proto__` in records and checkpoints, including during CDC snapshots and incremental reads.

CDC checkpoints include the server UUID, database, selected streams, and a schema fingerprint. After a schema change or a change to the selected streams, rediscover the catalog and reset the source state to start a fresh snapshot. Checkpoints from the earlier state format also require a source state reset. Database DDL and XA transactions encountered in the binlog pause the sync with a configuration error so the source can establish a fresh snapshot.

`mysql-source.json`:

```json
{
  "host": "localhost",
  "port": 3306,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "cursor_fields": {"customers": "updated_at"},
  "fetch_size": 500,
  "checkpoint_interval": 1000
}
```

`mysql-destination.json`:

```json
{
  "host": "localhost",
  "port": 3306,
  "database": "warehouse",
  "username": "airbyte_writer",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "write_batch_size": 500
}
```

Use `ssl_mode` values `require`, `verify_ca`, or `verify_identity` for encrypted connections; `ssl_ca_certificate` accepts a PEM certificate. The default is `require`.

PostgreSQL and MySQL sources and destinations can connect through an SSH bastion. Omit `tunnel_method` or set its nested method to `NO_TUNNEL` for a direct connection. For key authentication, set the bastion host, port, operating-system username, and private key. An encrypted key can use `ssh_key_passphrase`; an optional `tunnel_host_key_fingerprint` pins the bastion's SHA-256 host key.

```json
{
  "tunnel_method": {
    "tunnel_method": "SSH_KEY_AUTH",
    "tunnel_host": "bastion.example.com",
    "tunnel_port": 22,
    "tunnel_user": "airbyte",
    "ssh_key": "<ssh-private-key>",
    "tunnel_host_key_fingerprint": "SHA256:<base64-fingerprint>"
  }
}
```

For password authentication, use `SSH_PASSWORD_AUTH` and `tunnel_user_password` in the same object. This configuration works with normal database connections and CDC.

`mysql-cdc-source.json`:

```json
{
  "host": "localhost",
  "port": 3306,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "disable",
  "replication_method": "CDC",
  "table_names": ["customers", "orders"],
  "cdc_server_id": 123456
}
```

Run a CDC sync with the same CLI:

```sh
airbyte sync --source mysql --source-config mysql-cdc-source.json \
  --destination mysql --destination-config mysql-destination.json \
  --state .airbyte-state.json
```

Run a MySQL-to-MySQL sync with the standard CLI:

```sh
airbyte sync --source mysql --source-config mysql-source.json \
  --destination mysql --destination-config mysql-destination.json \
  --state .airbyte-state.json
```

## Sync Microsoft SQL Server databases

The built-in Microsoft SQL Server source discovers tables and views across user schemas. Set `schemas` to select schemas, `table_names` to select qualified `schema.table` streams, and `cursor_fields` to enable cursor-based incremental reads. Set `replication_method.method` to `CDC` to use SQL Server change data capture with an initial snapshot and resumable per-stream LSN checkpoints. Big integers, fixed-point numbers, and high-precision times are emitted as strings to preserve their database precision. Cursor syncs replay the stream once when upgrading an older fixed-point or high-precision time checkpoint, then resume from exact boundaries. CDC incremental streams require a primary key and a capture instance that tracks every source column. The destination writes typed tables under the stream namespace or `default_schema`, and supports append, overwrite, and append-dedup using configured or source-defined primary keys. Connections support SQL Server login credentials, encrypted TLS with optional certificate validation, and the shared SSH bastion configuration.

Schemas and tables can contain dots. Catalog streams retain each name separately. When a `schema.table` configuration entry matches multiple pairs, use `schemas` to narrow the selection.

`mssql-source.json`:

```json
{
  "host": "localhost",
  "port": 1433,
  "database": "app",
  "username": "airbyte_reader",
  "password": "<database-password>",
  "ssl_mode": "require",
  "schemas": ["dbo"],
  "cursor_fields": {"dbo.customers": "updated_at"},
  "fetch_size": 500,
  "checkpoint_interval": 1000
}
```

`mssql-destination.json`:

```json
{
  "host": "localhost",
  "port": 1433,
  "database": "warehouse",
  "username": "airbyte_writer",
  "password": "<database-password>",
  "ssl_mode": "require",
  "default_schema": "dbo",
  "write_batch_size": 500
}
```

The default `ssl_mode: "verify-full"` validates the server certificate and hostname. Set `ssl_ca_certificate` to supply a PEM certificate authority. The `require` mode encrypts the connection and trusts the server certificate. Omit `tunnel_method` for a direct connection or configure the shared SSH bastion fields shown in the MySQL example.

SQL Server publishes staged replacements and refresh generation cleanup in one transaction. Selected table resets also share a transaction. A rollback restores the previous target data. Target schema additions are prepared before publication and remain available for a later sync. If the commit outcome is uncertain, the connector reports the affected tables for review. Destination names are checked using the database catalog collation before writing.

Discovered exact numeric, temporal, and binary columns include string length bounds, allowing SQL Server to use these values as deduplication keys while retaining their precision. Binary keys support up to 900 bytes and use `VARBINARY`. Rediscover older catalogs to include these bounds.

For deduplicated writes, SQL Server checks that a reused index is unique, enabled, unfiltered, and covers the configured primary key.

To enable CDC, run `sys.sp_cdc_enable_db` for the database, then `sys.sp_cdc_enable_table` for each table to capture. Set `ALLOW_SNAPSHOT_ISOLATION ON` so the initial snapshot reads a consistent database view. Grant the source user `SELECT` on the captured columns and membership in any CDC gating role configured for the table. A source configuration selects CDC with:

```json
{
  "replication_method": {
    "method": "CDC"
  }
}
```

Configure CDC retention to cover the longest expected interval between successful syncs, so saved LSN checkpoints remain available for the next read.

Run a SQL Server-to-SQL Server sync with the standard CLI:

```sh
airbyte sync --source mssql --source-config mssql-source.json \
  --destination mssql --destination-config mssql-destination.json \
  --state .airbyte-state.json
```

## Sync Oracle databases

Oracle source catalogs preserve the spelling of quoted schemas, tables, and columns. Name settings prefer an exact match and accept a case-insensitive match when it identifies one object. Use the exact spelling when multiple objects share a case-insensitive name. Oracle destinations uppercase table names. Set distinct `destination_object_name` values when streams would share a target table.

Oracle publishes overwrite data and refresh generation cleanup in one transaction after preparing target schemas. Staging tables remain available for recovery when the commit outcome is uncertain. Prepared target tables remain available for review after a failed publication.

Oracle reads dates and timestamps with up to nine fractional digits. Timezone-aware values are emitted in UTC and timezone-free values use UTC as their representation. Decimal values retain their precision, with larger values emitted as strings. The destination uses Oracle conversions for decimal and timestamp values and creates timestamp columns with nine-digit precision. Existing numeric and timestamp columns are checked against each supplied value so precision changes are reported with the column name.

The built-in Oracle source discovers tables and views in the configured schemas. Set `connection_data.service_name` or `connection_data.sid` to select the database service, and add `cursor_fields` entries keyed by `schema.table` for incremental reads. The source saves per-stream cursor checkpoints and reads inclusively from the saved boundary. Numeric cursor boundaries retain their decimal representation, including values beyond JavaScript's safe integer range. Timestamp cursors retain up to nine fractional digits. Timezone-aware cursors are emitted in UTC, and timezone-free cursors use UTC as their representation. Older numeric and timestamp checkpoints replay the stream once to establish an exact boundary. The destination creates schema-typed tables and supports append, overwrite, and append-dedup. Append-dedup uses the configured primary key, or the source-defined primary key, to upsert current records and apply CDC tombstones and truncate markers. Overwrite streams and full-refresh append-dedup syncs publish a staged replacement, and refresh generations remove earlier rows after the refreshed data is committed. Oracle Thin mode is used by default, and connections can pass through the shared SSH bastion configuration. Set `encryption.encryption_method` to `tls_wallet` with a wallet directory containing `ewallet.pem` for a TCPS connection; an encrypted wallet can use `wallet_password`. Set `ssl_server_cert_dn` when certificate identity should match an explicit distinguished name.

`oracle-source.json`:

```json
{
  "host": "localhost",
  "port": 1521,
  "username": "airbyte_reader",
  "password": "<database-password>",
  "connection_data": {"service_name": "FREEPDB1"},
  "schemas": ["APP"],
  "cursor_fields": {"APP.CUSTOMERS": "UPDATED_AT"},
  "fetch_size": 500,
  "checkpoint_interval": 1000
}
```

`oracle-destination.json`:

```json
{
  "host": "localhost",
  "port": 1521,
  "username": "airbyte_writer",
  "password": "<database-password>",
  "connection_data": {"service_name": "FREEPDB1"},
  "schema": "AIRBYTE",
  "write_batch_size": 500
}
```

Run an Oracle-to-Oracle sync with the standard CLI:

```sh
airbyte sync --source oracle --source-config oracle-source.json \\
  --destination oracle --destination-config oracle-destination.json \\
  --state .airbyte-state.json
```

## Sync BigQuery datasets

BigQuery `RANGE` fields use `start` and `end` objects, with `null` for unbounded endpoints. The source preserves the range element type for BigQuery destinations. `FLOAT64` special values are emitted as `NaN`, `Infinity`, and `-Infinity` strings. BigQuery `JSON` fields use a `value` object so a JSON literal `null` remains distinct from SQL `NULL`. JSON numbers retain their values when they can be represented exactly and report a field-specific error when greater precision is needed.

The BigQuery `append_dedup` destination applies CDC deletes and truncates. It accepts nullable key schemas and checks that each record has a scalar key value. It preserves omitted fields during partial updates and requires an existing destination row for those updates. Both Cloud Storage staging and batched inserts preserve change order.

JSON columns are staged as text and parsed by BigQuery when records are inserted or merged. This uses temporary tables and query jobs for both loading methods. Temporary tables have a seven-day expiration, refreshed during long writes, and are removed after use.

Existing BigQuery tables can receive new nested fields. Schema updates preserve existing field metadata and retry when a concurrent update changes the table. Staged writes and replacement publication match nested fields by name.

BigQuery overwrite and full-refresh deduplication stage their data and publish the replacement tables together in a transaction. Checkpoints are acknowledged after publication. A transaction supports up to 100 replacement tables, so larger refreshes can use separate connections.

Publication follows [BigQuery's DML requirements](https://cloud.google.com/bigquery/docs/data-manipulation-language). When a target has recent REST-streamed rows, allow its streaming buffer to clear before publishing the replacement.

The built-in BigQuery source discovers tables, views, and snapshots across the selected project or dataset, and carries nested fields and BigQuery types into the stream schema. Add `cursor_fields` entries keyed by `dataset.table` to enable per-stream incremental reads. The destination creates its dataset and tables as needed, supports append, overwrite, and primary-key deduplicated writes, and defaults to newline-delimited JSON load jobs staged in Cloud Storage. Set `loading_method` to `batched_inserts` for smaller volumes; both loading methods commit stream checkpoints after destination writes complete. Use a staging bucket in a location compatible with the destination dataset.

`bigquery-source.json`:

```json
{
  "project_id": "analytics-project",
  "dataset_id": "sales",
  "job_project_id": "billing-project",
  "dataset_location": "US",
  "credentials_json": "<service-account-json>",
  "cursor_fields": {"sales.orders": "updated_at"},
  "fetch_size": 1000
}
```

`bigquery-destination.json`:

```json
{
  "project_id": "analytics-project",
  "dataset_id": "airbyte",
  "job_project_id": "billing-project",
  "dataset_location": "US",
  "credentials_json": "<service-account-json>",
  "loading_method": "gcs_staging",
  "gcs_bucket": "airbyte-staging",
  "gcs_path_prefix": "airbyte/bigquery",
  "write_batch_size": 500
}
```

Run a BigQuery-to-BigQuery sync with the standard CLI:

```sh
airbyte sync --source bigquery --source-config bigquery-source.json \\
  --destination bigquery --destination-config bigquery-destination.json \\
  --state .airbyte-state.json
```

## Sync Snowflake tables

The built-in Snowflake source discovers tables and views in the configured database, and supports full-refresh and cursor-based incremental reads. Add `cursor_fields` entries keyed by `schema.table` to enable incremental reads for selected streams. The source checkpoints each stream after its query completes. Fixed-point cursors use the column's precision and scale for boundary comparisons, and require that metadata to be available. Authentication supports key-pair credentials, a programmatic access token, or username and password.

`snowflake-source.json`:

```json
{
  "host": "account.region.snowflakecomputing.com",
  "role": "AIRBYTE_READER",
  "warehouse": "INGESTION_WH",
  "database": "ANALYTICS",
  "schema": "PUBLIC",
  "credentials": {
    "auth_type": "Key Pair Authentication",
    "username": "AIRBYTE_SVC",
    "private_key": "<pkcs8-private-key>"
  },
  "cursor_fields": {"PUBLIC.ORDERS": "UPDATED_AT"},
  "fetch_size": 1000
}
```

Run a Snowflake-to-file sync with the standard CLI:

```sh
airbyte sync --source snowflake --source-config snowflake-source.json \\
  --destination jsonl-file --destination-config destination.json \\
  --state .airbyte-state.json
```

The Snowflake destination writes typed tables with append, overwrite, or append-dedup modes. It loads record batches through a Snowflake internal stage, stores Airbyte metadata alongside stream fields, and acknowledges state after the corresponding batch is loaded. Overwrite and full-refresh dedup syncs install the completed table after the stream finishes.

`snowflake-destination.json`:

```json
{
  "host": "account.region.snowflakecomputing.com",
  "role": "AIRBYTE_WRITER",
  "warehouse": "INGESTION_WH",
  "database": "ANALYTICS",
  "schema": "PUBLIC",
  "raw_data_schema": "AIRBYTE_INTERNAL",
  "credentials": {
    "auth_type": "Key Pair Authentication",
    "username": "AIRBYTE_SVC",
    "private_key": "<pkcs8-private-key>"
  },
  "cdc_deletion_mode": "Hard delete",
  "number_data_type": "NUMBER(38,9)",
  "trim_space": true,
  "retention_period_days": 1,
  "write_batch_size": 500
}
```

Run a Snowflake-to-Snowflake sync with the standard CLI:

```sh
airbyte sync --source snowflake --source-config snowflake-source.json \\
  --destination snowflake --destination-config snowflake-destination.json \\
  --state .airbyte-state.json
```

## Sync Salesforce objects

The built-in Salesforce source discovers queryable standard and custom objects available to the authenticated user. It reads object records with Bulk API 2.0 query jobs when the selected fields support them, and uses REST query pagination for compound fields. Incremental streams default to `SystemModstamp`, `LastModifiedDate`, or `CreatedDate` when available, and re-read the configured lookback window before each checkpoint. The source accepts a refresh token or an External Client App client-credentials grant, including sandbox and My Domain settings.

Bulk API records stream as they arrive. Once the checkpoint interval is reached, the source saves progress at the end of a verified results page. It checks UTF-8, CSV columns, typed values and the page count when Salesforce supplies one. If a page needs to be retried, resume with the last saved state. Use the Salesforce record ID as a destination key to handle replay.

`salesforce-source.json`:

```json
{
  "auth_type": "Client",
  "client_id": "<consumer-key>",
  "client_secret": "<consumer-secret>",
  "refresh_token": "<refresh-token>",
  "is_sandbox": false,
  "object_names": ["Account", "Contact"],
  "start_date": "2025-01-01",
  "lookback_window": "PT10M"
}
```

For an External Client App, set `auth_type` to `ClientCredentials` and provide `domain_url`, `client_id`, and `client_secret`. Set `cursor_fields` to choose a date or datetime cursor for individual objects. When Salesforce rotates a refresh token during a sync, the source emits a connector configuration update so the new token can be saved.

Run a Salesforce-to-file sync with the standard CLI:

```sh
airbyte sync --source salesforce --source-config salesforce-source.json \\
  --destination jsonl-file --destination-config destination.json \\
  --state .airbyte-state.json
```

## Sync Kafka topics

Install the connector driver alongside `airbyte-typescript` with `npm install @confluentinc/kafka-javascript`.

The built-in Kafka source reads JSON values or Confluent-framed Avro values, with optional Schema Registry credentials and schema references. JSON messages are checked for UTF-8 and number precision before their offsets advance. Store high-precision JSON values as strings to retain them in records. Select partitions with `assign` or match topics with a regular expression using `subscribe`. Stream checkpoints preserve the next offset for each partition. With `enable_auto_commit` disabled, partitions awaiting their first checkpoint start according to `auto_offset_reset`, even when a group ID is configured. A latest start records the initial offsets even when the topic is idle. When enabled, Kafka also commits consumer-group offsets independently. The per-sync message limit includes tombstones. Broker connections support plaintext, SASL, OAuth bearer, Kerberos, and AWS MSK IAM authentication.

When resuming, the source checks saved offsets against the retained range for each partition. The range includes the next offset after the final committed message. If retention has moved past a checkpoint, the error identifies the topic, partition, saved offset and available range. Restore the missing records from an archive before starting a new checkpoint at the first retained offset.

The source waits for each assigned partition to reach its current end before counting idle polls. This also applies to manually assigned partitions. The request timeout limits how long the connector waits for progress while catching up. Once caught up, `polling_time` and `repeated_calls` control when an idle sync finishes.

`kafka-source.json`:

```json
{
  "bootstrap_servers": "localhost:9092",
  "subscription": {
    "subscription_type": "subscribe",
    "topic_pattern": "orders-.*"
  },
  "MessageFormat": {
    "deserialization_type": "JSON"
  },
  "protocol": {
    "security_protocol": "PLAINTEXT"
  },
  "auto_offset_reset": "earliest",
  "max_records_process": 100000
}
```

For Avro, set `MessageFormat.deserialization_type` to `AVRO`, then provide `schema_registry_url` and optional `schema_registry_username` and `schema_registry_password`. `deserialization_strategy` accepts `TopicNameStrategy`, `RecordNameStrategy`, or `TopicRecordNameStrategy`.

Kafka preserves Avro `long` values in the root schema and its references. Values from `-9007199254740991` through `9007199254740991` stay JSON numbers. Values outside that range arrive as decimal strings.

The Kafka destination appends JSON records to a fixed topic or a topic rendered from `{namespace}` and `{stream}`. Each message has an Airbyte ID key and an envelope containing `_airbyte_ab_id`, `_airbyte_emitted_at`, `_airbyte_data`, and `_airbyte_stream`. Producer durability, idempotence, compression, batching, and socket settings are configurable. Use `acks: "all"` for broker-confirmed delivery before forwarding checkpoints.

`kafka-destination.json`:

```json
{
  "bootstrap_servers": "localhost:9092",
  "topic_pattern": "airbyte_{namespace}_{stream}",
  "protocol": {
    "security_protocol": "PLAINTEXT"
  },
  "acks": "all",
  "enable_idempotence": true,
  "compression_type": "gzip",
  "batch_size": 16384,
  "linger_ms": 5,
  "max_in_flight_requests_per_connection": 5,
  "client_dns_lookup": "use_all_dns_ips",
  "buffer_memory": 33554432,
  "max_request_size": 1048576,
  "retries": 2147483647,
  "socket_connection_setup_timeout_ms": 10000,
  "socket_connection_setup_timeout_max_ms": 30000,
  "max_block_ms": 60000,
  "request_timeout_ms": 30000,
  "delivery_timeout_ms": 120000,
  "send_buffer_bytes": 131072,
  "receive_buffer_bytes": 32768
}
```

Run a Kafka-to-file sync with the standard CLI:

```sh
airbyte sync --source kafka --source-config kafka-source.json \\
  --destination jsonl-file --destination-config destination.json \\
  --state .airbyte-state.json
```

## Sync Elasticsearch indexes

The built-in Elasticsearch source discovers user indices and destination-managed aliases under their logical names. It derives each stream schema from its mapping and reads documents with scroll pagination. Unfamiliar field types use an unconstrained schema that preserves their JSON values. The `read_page_size` setting controls the number of documents per page and defaults to 1000. Each response can contain up to 64 MiB, and smaller pages help with large documents. Search pages are checked for completeness and JSON number precision before the source acknowledges a stream. Store high-precision values as strings in Elasticsearch to preserve them in JSON records. It supports full refresh. The source and destination share endpoint, authentication, CA certificate, path prefix, and SSH bastion settings.

`elasticsearch-source.json`:

```json
{
  "endpoint": "https://localhost:9200",
  "pathPrefix": "",
  "authenticationMethod": {
    "method": "basic",
    "username": "elastic",
    "password": "<password>"
  }
}
```

Run an Elasticsearch-to-JSONL sync with the standard CLI:

```sh
airbyte sync --source elasticsearch --source-config elasticsearch-source.json \
  --destination jsonl-file --destination-config destination.json \
  --state .airbyte-state.json
```

The Elasticsearch destination writes each configured stream to an index, prefixing namespaced streams with their namespace. It supports append, overwrite, and append-dedup modes and batches writes through the bulk API. Append preserves repeated records. Append-dedup requires upsert and a scalar primary key for every record. Incremental append-dedup updates documents by key, while full-refresh append-dedup stages a replacement. Typed dedup keys use a stable hash. With upsert enabled, overwrite also uses configured keys for document IDs. Single-field overwrite keys use the ID directly when it fits Elasticsearch's limit and identifies the value unambiguously. Composite, longer, and ambiguous overwrite keys use a stable hash. The sink generates an ID for each overwrite record that needs a key. The endpoint can use basic authentication or an API key, a custom CA certificate, a path prefix, and the shared SSH bastion settings.

Append-dedup applies CDC deletes and truncation in arrival order. Partial CDC updates preserve omitted fields and replace explicitly supplied values, including nested objects and nulls. They require a matching destination document and Painless inline scripting. Refresh generations are stored in `_airbyte_generation_id`. Incremental refreshes remove older documents after all writes succeed and release checkpoints after cleanup.

Start with a full-refresh append-dedup sync when converting an existing index or changing its keys. Append writes clear the saved key layout, and the next full refresh establishes it again. Use a dedicated destination for incremental append-dedup. The destination checks the index identity and key layout at checkpoints. Append-dedup requires access to index settings and mappings, and refresh cleanup and CDC truncation require document deletion privileges. Destinations with ingest pipelines or routed aliases can use a dedicated unrouted index for deduplication.

Overwrite stages each sync in a unique index. The default `atomic_alias` strategy publishes all replacement aliases in one update and acknowledges checkpoints after publication. An existing concrete target becomes an alias with the same name. APIs that require a concrete index can use `concrete_index`, which temporarily blocks writes and keeps a recovery copy during publication. This strategy requires green health for existing indices and standard replica settings. Recovery copies are retained and identified in the error if recovery needs attention.

The default `preserve_existing` mapping strategy copies the existing mapping and compatible index settings, including analysis and shard and replica settings. `infer_from_records` creates a fresh mapping using the cluster's applicable templates. For an alias spanning several indices, mapping preservation uses its designated write index. Overwrite targets work best as dedicated indices or unrouted aliases with consistent filters. Use a dedicated target and staging template for hidden, lifecycle-managed, or pipeline-managed indices. Concrete indices also need a dedicated target when other aliases reference them. The destination cleans up its unreferenced staging and previous indices when it can verify their ownership. Foreign backing indices remain available for their existing uses.

`elasticsearch-destination.json`:

```json
{
  "endpoint": "https://localhost:9200",
  "pathPrefix": "",
  "upsert": true,
  "overwrite_strategy": "atomic_alias",
  "mapping_strategy": "preserve_existing",
  "authenticationMethod": {
    "method": "basic",
    "username": "elastic",
    "password": "<password>"
  }
}
```

Run a JSONL-to-Elasticsearch sync with the standard CLI:

```sh
airbyte sync --source jsonl-file --source-config source.json \
  --destination elasticsearch --destination-config elasticsearch-destination.json \
  --state .airbyte-state.json
```

## Write Iceberg tables to S3 Data Lake

The S3 Data Lake destination writes typed Iceberg tables through REST, Nessie, Polaris, or AWS Glue catalogs. It supports append, overwrite, and append-dedup sync modes, schema evolution, S3-compatible endpoints, and branch-based overwrite publication. Destination catalog discovery lists existing tables in the configured default namespace and reports append-dedup when Iceberg identifier fields provide matching keys.

`s3-data-lake-destination.json`:

```json
{
  "catalog_type": {
    "type": "REST",
    "catalog_uri": "https://catalog.example.com/v1",
    "warehouse": "production",
    "token": "<bearer-token>"
  },
  "s3_bucket_name": "analytics-lake",
  "s3_bucket_region": "us-east-1",
  "warehouse_location": "s3://analytics-lake/warehouse",
  "aws_authentication": {
    "method": "access_key",
    "access_key_id": "<access-key-id>",
    "secret_access_key": "<secret-access-key>"
  },
  "default_namespace": "analytics",
  "main_branch_name": "main",
  "normalize_column_names": true,
  "flush_batch_size_mb": 16
}
```

For AWS Glue, set `catalog_type` to `{ "type": "AWS Glue" }`; the catalog ID can be supplied when needed, and the default credential chain or an IAM role can authenticate AWS access. Nessie accepts a catalog URI, warehouse, and optional token. Polaris accepts the catalog name, client credentials, and optional OAuth scope, token server URI, and realm. Configure `aws_authentication` with access keys for S3 credentials on REST, Nessie, and Polaris catalogs.

Run a JSONL-to-Iceberg sync with the standard CLI:

```sh
airbyte sync --source jsonl-file --source-config source.json \
  --destination s3-data-lake --destination-config s3-data-lake-destination.json \
  --state .airbyte-state.json
```

Append-dedup streams use the configured primary key. For existing tables, full-refresh overwrite and append-dedup publish through a staging branch.

Use `"object_mode": "struct"` on a new destination table to query nested fields directly.
For example, declare `customer` as an object with a string property named `city` and query
`SELECT customer.city FROM orders`. Objects in lists use the same mapping. Field names,
required properties and nullable values follow the stream schema at each level.
Declare all incoming properties before syncing. A further optional property can be added
on the next sync. The destination checks for undeclared fields before writing each record.

The default `"object_mode": "json"` preserves existing JSON text columns. Struct mode
also keeps free-form objects, mixed-type values and containers beyond 32 levels as JSON text.

With `"normalize_column_names": true`, each Iceberg field records its original source
name in its documentation. For example, `Order ID` and `Order-ID` can become `order_id`
and `order_id_1`. The destination keeps these names and field IDs when a sync reorders
properties or adds another field. This also applies to primary keys and fields inside
structs and lists. Keep the annotation line when editing a field description.

For an existing table the destination adopts unique matches automatically. When it
reports an ambiguous mapping, use the original catalog and known rows to confirm
which source supplied each column. In the Iceberg schema editor, keep the field
description and add a separate line with the original name as a JSON string.
For example, if the original `Order-ID` supplied `order_id_1`, add
`airbyte.source-name.v1="Order-ID"` to that field. Repeat for each colliding
column, then resume from the saved checkpoint. To establish a fresh mapping,
run a full sync to a new table and compare the rows before switching readers.

For an incremental `append_dedup` replica, set `"cdc_mode": "current_state"` in the destination configuration.
Declare `_ab_cdc_deleted_at` and `_ab_cdc_truncate` in the stream schema to apply those operations.
A populated deletion timestamp removes the keyed row. A true truncate marker clears the stream and accepts
an optional key. Changes apply in source order. An omitted field keeps its previous value, explicit null clears
it, and reinserting a deleted key starts a fresh row.

Use one ordered writer per table. The destination commits buffered changes before acknowledging a checkpoint.
After an interruption, replay from the last saved checkpoint to restore the same live rows. The default
`"cdc_mode": "preserve"` stores markers as ordinary fields. Append and full-refresh syncs retain their
existing behavior in both modes.

## Sync MongoDB collections

The built-in MongoDB source discovers collections across one or more databases, samples nested BSON fields for stream schemas, and supports full refresh plus incremental change-stream syncs. Full refresh works with standalone deployments and resumes from its saved snapshot position on append retries. Incremental sync uses change streams on replica sets and sharded clusters. The source captures a change-stream start point before the initial snapshot and saves per-collection snapshot and resume-token checkpoints. Snapshot checkpoints follow BSON sort order across different `_id` types.

`mongodb-source.json`:

```json
{
  "connection_string": "mongodb://localhost:27017/shop",
  "collection_names": ["orders", "customers"],
  "sample_size": 1000,
  "fetch_size": 500,
  "checkpoint_interval": 1000,
  "max_events_per_sync": 10000
}
```

Use `database` to select one database explicitly, or `databases` to read several databases; when neither is set, the source uses the database in the connection string. When multiple databases are selected, use `database.collection` entries in `collection_names` to identify a collection uniquely. The MongoDB URI carries authentication, TLS, and replica-set connection options.

Run a MongoDB-to-BigQuery sync with the standard CLI:

```sh
airbyte sync --source mongodb --source-config mongodb-source.json \\
  --destination bigquery --destination-config bigquery-destination.json \\
  --state .airbyte-state.json
```

The MongoDB destination writes each stream to a collection. Each document contains a generated string `_id`, a BSON Timestamp in `_airbyte_emitted_at`, and the source record as an object in `_airbyte_data`. It supports append and overwrite; overwrite stages each stream and publishes the collection after the sync finishes.

`mongodb-destination.json`:

```json
{
  "connection_string": "mongodb://localhost:27017/analytics",
  "database": "airbyte",
  "collection_prefix": "",
  "write_batch_size": 500
}
```

Run a MongoDB-to-MongoDB sync with the standard CLI:

```sh
airbyte sync --source mongodb --source-config mongodb-source.json \\
  --destination mongodb --destination-config mongodb-destination.json \\
  --state .airbyte-state.json
```

## Run process connectors

The local runner can launch executables and Docker images that implement the Airbyte STDIO interface. Pass fixed executable arguments as a JSON string array:

```sh
node dist/cli.js sync \
  --source-executable python \
  --source-args '["/opt/connectors/source/main.py"]' \
  --source-config source.json \
  --destination-executable node \
  --destination-args '["/opt/connectors/destination/dist/main.js"]' \
  --destination-config destination.json \
  --state .airbyte-state.json
```

The runner writes connector configuration, catalogs, and state to private temporary files and connects record streams through JSONL standard input and output.

During syncs, pending checkpoints use a small in-memory buffer. Large queues spill to private temporary SQLite files under the operating system's temporary directory. Set `TMPDIR` to a directory with enough free space for outstanding checkpoints. The runtime removes these files when the sync closes, including after errors and cancellation. An abrupt process termination can leave temporary directories named `airbyte-values-*` behind. Values in these files can contain source data, so use a trusted temporary directory and disk storage.

External connector stdout accepts Airbyte messages and unstructured log lines. Unrecognized lines are forwarded as `INFO` log messages. Malformed Airbyte messages fail the operation, and protocol input is validated as JSONL.

The default protocol line size is up to 128 MiB. `readAirbyteMessages` accepts `maxLineBytes`, and process connector commands accept `maxMessageBytes`, to set another positive byte limit or use `null` for an unlimited line.

For Airbyte connector images, pass image names directly. The runner mounts protocol files at `/airbyte` and starts each image with its protocol command:

```sh
node dist/cli.js sync \
  --source-image <source-image> \
  --source-config source.json \
  --destination-image <destination-image> \
  --destination-config destination.json \
  --docker-runtime docker \
  --state .airbyte-state.json
```

Use `--docker-args '["--network","host"]'` for runtime options and `--docker-user <uid:gid>` to select a container user.
The selected container user needs access to the mounted work directory and its private configuration files. With user namespaces, check the container-to-host UID mapping as well.

When both process connectors advertise the same IPC data-channel version and support Protobuf or JSONL over SOCKET, syncs transfer records directly over shared Unix sockets. The runtime prefers Protobuf when both connectors support it and otherwise uses JSONL. Logs and checkpoint control stay on STDIO. Destination checkpoints are released after the matching source state arrives on the control channel, preserving per-stream and global state order while records move over sockets. The default socket count is twice the smaller connector CPU limit; Docker CPU flags such as `--cpus` and `--cpuset-cpus` inform that limit, with Node's available parallelism as the default. Set `--socket-count <1-1024>` on `sync` to override it, or on `serve` to apply the override to control-plane sync jobs. Field selection, active file transfers, refresh jobs, and mapper transforms use STDIO. File-based streams whose configured catalogs set `include_files` to `false` can use SOCKET when both connectors advertise a compatible data channel.

Control-plane connections also use SOCKET when destination routing preserves stream names and namespaces. Prefixes, namespace changes, and partial stream selections use STDIO so the runtime can apply routing and selection to each record.

Look for `recordCountsScope: "checkpointed"` in sync results, job attempts, and webhooks. Socket totals cover the statistics supplied with checkpoints. Account separately for records after the last checkpoint and any batches whose checkpoints omit statistics.

Included raw files share a per-sync staging directory. The runtime mounts it at `/airbyte/staging/files` for both Docker actors and sets `AIRBYTE_STAGING_DIRECTORY` to that path. Each actor uses a private work directory for its config, catalog, and state files. The runtime verifies that file references resolve to files inside the shared staging directory, then removes the staging directory when the sync completes.

## Create a file-transfer connector

TypeScript connectors can opt into file transfers with `supportsFileTransfer = true`. The final optional argument to `read()` and `write()` provides `directory` and `stagingDirectory` paths for the current sync. Write files under `stagingDirectory`, then set each record's `file_reference.staging_file_url` to the file's absolute path and include its `source_file_relative_path` and `file_size_bytes`. The runtime keeps those paths available to both actors for the sync.

## Run the control plane

Worker recovery resumes from the last acknowledged checkpoint. Unexpected interruptions count toward the configured retry limits, including interruptions after a job is claimed. Orderly shutdowns preserve the retry allowance.

Scheduled connections recover their next run from the last sync start time if a worker stops before rescheduling. Cancelled jobs use their completion time. Schedule changes and pauses are applied when the next run is calculated.

Connection edits use the saved settings as a snapshot. If a sync or another edit changes those settings first, the API returns HTTP 409. Fetch the latest connection and retry the edit.

Start the local Airbyte API with SQLite metadata and per-connection sync state:

```sh
npm run build
export AIRBYTE_SECRETS_KEY="<stable-key-from-your-secret-manager>"
node dist/cli.js serve --host 127.0.0.1 --port 8000
```

Generate a key once with `openssl rand -hex 32` and keep that value in the environment used to start the control plane so saved configurations remain available on later runs. Source and destination configurations, connection catalogs, stream configurations, source schema snapshots, pending schema reviews, application credentials, sync checkpoints, and persisted job catalogs and results are encrypted in the selected metadata database with AES-256-GCM. When SQLite is selected, existing values are upgraded when the control plane starts. The API base URL is http://127.0.0.1:8000/api/public/v1. The default SQLite database is stored in the .airbyte directory.

Set `AIRBYTE_DATABASE_URL` to use PostgreSQL for shared control-plane metadata and per-connection sync state. PostgreSQL schema migrations run during startup, and multiple worker processes can claim separate jobs from the shared queue. Keep `AIRBYTE_SECRETS_KEY` consistent across control-plane instances. Set `databasePoolMax` to at least `2` for each PostgreSQL process to reserve a coordination session alongside regular database work. Omit the database URL to use SQLite, the default. Set `databasePath` to choose the SQLite file.

PostgreSQL coordination locks are scoped to the active schema. When upgrading from a version with database-wide locks, stop all workers and upgrade them together before restarting. Use the same search path for every worker in a control plane.

When upgrading from file-based checkpoints, stop the existing workers and start the upgraded control plane once with its original data directory. Startup imports the connection checkpoints into the metadata database. For PostgreSQL deployments, complete this import before starting workers on other hosts. The original checkpoint files remain available for backup.

Move an existing SQLite control plane into an empty PostgreSQL database with `airbyte import-control-plane --from-sqlite .airbyte/airbyte.db --database-url "$AIRBYTE_DATABASE_URL"`. Import legacy checkpoint files on the upgraded SQLite control plane first, then stop it for the database import. Use the same `AIRBYTE_SECRETS_KEY` when starting the PostgreSQL control plane. The import preserves resource IDs, encrypted values, checkpoints, jobs, attempts, events, and webhook delivery history. PostgreSQL assigns worker ownership when its runner starts.

Library integrations can pass a `repository` to `startControlPlane` to supply an asynchronous storage adapter. `ControlPlaneRepository` is exported from the `airbyte-typescript/control-plane` entry point, and each adapter operation may return a value or a promise. Implement `getConnectionState`, `saveConnectionState`, and `initializeConnectionState` to persist checkpoints alongside connection metadata. Initialization preserves any checkpoint already stored. The PostgreSQL adapter is exported from the same entry point and can be configured with `databaseUrl`; `databasePoolMax` controls its connection pool size. For direct use, call `PostgresControlPlaneStore.connect({ pool })` with an existing `pg.Pool`.

Paginated API responses include `next` and `previous` URLs. The default links are origin-relative paths. For absolute pagination URLs and proxy deployments, set `AIRBYTE_PUBLIC_URL` to the public HTTPS origin or path prefix.

Bearer authentication is enabled by default. On loopback, the workbench opens a setup flow for the first application. For a server bound to a network interface, configure an application or seed one with `AIRBYTE_API_CLIENT_ID` and `AIRBYTE_API_CLIENT_SECRET` before startup. Use `--no-auth` on loopback for local development; the library also accepts `apiAuthentication: false`. Application secrets are encrypted in the selected metadata database with `AIRBYTE_SECRETS_KEY`. The API supports `GET /applications`, `GET /applications/{applicationId}`, and `DELETE /applications/{applicationId}`; application details include the client ID and secret. The `POST /applications/token` endpoint accepts JSON or form-encoded `client_id`, `client_secret`, and `grant-type: "client_credentials"`; it returns a signed token valid for 3 minutes by default. Pass it as `Authorization: Bearer <access-token>` on API requests. `AIRBYTE_API_TOKEN_SIGNING_KEY` sets a dedicated signing key; otherwise the client secret derives it.

API error responses use Airbyte's RFC 7807 fields: `title`, `detail`, `type`, and a string `status` that matches the HTTP response. The `message` field remains available as a compatibility alias, and authentication errors include the `WWW-Authenticate: Bearer` header. Server-side failures return safe problem details and write bounded diagnostics to stderr; actionable connector and OAuth setup errors retain their client guidance.

Open http://127.0.0.1:8000/ for the administration workbench. It brings workspace overview, API application management, connector discovery, source and destination configuration, declarative source definitions, stream selection, connection editing and scheduling, sync/clear/refresh job controls, and job details with attempt history and connector events into the local control plane. Sign in with application credentials; on a new loopback workspace, create the first application from the setup page. The workbench keeps credentials in page memory and refreshes short-lived access tokens as needed.

Connections support `namespaceDefinition` values `destination`, `source`, and `custom_format`, plus `namespaceFormat` and `prefix`. The default `destination` mode uses the destination connector’s configured default namespace. `source` mirrors the source namespace, while custom formats can include `${SOURCE_NAMESPACE}`. Prefixes are prepended to stream names at the destination. These settings apply to sync and clear jobs and are available in the connection editor and Public API.

When streams are renamed, checkpoints use the destination names during writes and retain the source names in saved state. This lets each destination commit the corresponding stream while later syncs resume from the source checkpoint.

Record transforms preserve the source stream identity by default. Supply a corresponding destination catalog in source catalog order to rename streams.

When record filters are applied, checkpoint counts sent to the destination reflect the records delivered. Saved state retains the original source counts.

The first workspace is created automatically. Create additional workspaces with `POST /workspaces`, passing a JSON `name`; the response includes its `workspaceId`. List selected workspaces with the comma-separated `workspaceIds` query parameter, and include deleted workspace tombstones with `includeDeleted=true`. Update workspace names and notification settings with `PATCH /workspaces/{workspaceId}`. The Settings page and API support webhook notifications for successful syncs, failed syncs, applied schema updates, and schema updates that need review. Each event uses the Airbyte-compatible `notifications.<event>.webhook.enabled` and `url` fields. Delivery payloads include workspace, connection, source, destination, job progress, or schema-change details as appropriate. Webhooks are sent to public HTTP(S) addresses by default. For an internal service, pass `allowPrivateWebhookTargets: true` to `startControlPlane` or set `AIRBYTE_ALLOW_PRIVATE_WEBHOOK_TARGETS=true` in the CLI environment. Notification settings and queued payloads are encrypted in SQLite with `AIRBYTE_SECRETS_KEY`; a durable outbox retries delivery with capped backoff and exposes queue state through Prometheus metrics.

```json
{
  "notifications": {
    "success": { "webhook": { "enabled": true, "url": "https://hooks.example.com/airbyte" } },
    "failure": { "webhook": { "enabled": true, "url": "https://hooks.example.com/airbyte" } },
    "connection_update": { "webhook": { "enabled": true, "url": "https://hooks.example.com/airbyte" } },
    "connection_update_action_required": { "webhook": { "enabled": true, "url": "https://hooks.example.com/airbyte" } }
  }
}
```

Delete a workspace with `DELETE /workspaces/{workspaceId}`; this removes its actors, connections, definitions, tags, OAuth settings, secrets, queued webhook payloads, job history, and local sync state, and returns 204. The API retains its ID, name, creation time, and tombstone status for `includeDeleted` listings. The local control plane preserves one active workspace and protects active or retrying jobs during deletion. The JSONL connector can be registered and synced through the API:

### Actor OAuth

The workbench adds a provider authorization step when you choose an OAuth-enabled source or destination connector, then creates the actor when the provider returns. OAuth application credentials entered during setup are saved securely for workspace reuse. Set `AIRBYTE_PUBLIC_URL` to the HTTPS origin or path prefix ahead of `/api/public/v1` used by your public proxy before starting the control plane. The control plane registers `/api/public/v1/oauth/callback` as the provider callback. Initiate a source connector's declared OAuth flow with `POST /sources/initiateOAuth`:

```sh
API=http://127.0.0.1:8000/api/public/v1
curl -sS -X POST "$API/sources/initiateOAuth" \
  -H 'content-type: application/json' \
  -d '{"workspaceId":"<workspace-id>","sourceType":"<source-type>","redirectUrl":"https://app.example.com/oauth/complete","oAuthInputConfiguration":"{}"}'
```

Open the returned `redirect_url` to authorize the provider. On completion, the control plane redirects to `redirectUrl` with a `secret_id`. Pass that value as the top-level `secretId` when creating the source; include any remaining connector configuration in the same request. To update an existing source, pass the `secretId` to `PATCH /sources/{sourceId}` or `PUT /sources/{sourceId}` with its configuration. Destination OAuth uses the matching `POST /destinations/initiateOAuth` route with `destinationType`, and its returned `secret_id` is passed to `POST /destinations` or an update request for an existing destination. The workbench edit form offers an `Authorize and save` action for OAuth-enabled sources and destinations.

```sh
curl -sS -X POST "$API/destinations/initiateOAuth" \
  -H 'content-type: application/json' \
  -d '{"workspaceId":"<workspace-id>","destinationType":"<destination-type>","redirectUrl":"https://app.example.com/oauth/complete","oAuthInputConfiguration":"{}"}'
```

For an application with its own OAuth credentials, save a workspace override with `PUT /workspaces/{workspaceId}/oauthCredentials` and a body containing the actor's type (`source` or `destination`), connector `name`, and `configuration` object.

```sh
curl -sS -X PUT "$API/workspaces/<workspace-id>/oauthCredentials" \
  -H 'content-type: application/json' \
  -d '{"actorType":"source","name":"<source-type>","configuration":{"client_id":"<client-id>","client_secret":"<client-secret>"}}'

curl -sS -X POST "$API/sources" \
  -H 'content-type: application/json' \
  -d '{"workspaceId":"<workspace-id>","name":"Connected source","sourceType":"<source-type>","secretId":"<secret-id>","configuration":{}}'

curl -sS -X POST "$API/destinations" \
  -H 'content-type: application/json' \
  -d '{"workspaceId":"<workspace-id>","name":"Connected destination","destinationType":"<destination-type>","secretId":"<secret-id>","configuration":{}}'
```

Use `actorType: "destination"` and the destination connector name to save destination application credentials. The callback validates one-time OAuth state, exchanges the authorization code using the connector's `advanced_auth.oauth_config_specification`, and stores mapped token values in the encrypted secret store.

Create versioned declarative source definitions in the Sources workbench page or with `POST /workspaces/{workspaceId}/definitions/declarative_sources`, including a `name` and low-code `manifest`. The workbench offers a visual Builder for common HTTP API sources with configurable query parameters, headers, JSON and form bodies, and page, offset, and cursor pagination. Its YAML editor gives access to every declarative component supported by the runtime. Use `POST /workspaces/{workspaceId}/definitions/declarative_sources/parse` with `{"yaml":"..."}` to validate and parse YAML into a manifest, or `POST /workspaces/{workspaceId}/definitions/declarative_sources/format` with `{"manifest":{...}}` to format a manifest as YAML. The workbench opens a source configuration editor when you add an instance from a saved definition. Read definitions from the same API path, and use `GET`, `PUT`, or `DELETE` on the path with `/{definitionId}` to manage one definition. Updates accept a `manifest` and optional `version`; when omitted, the stored version advances by one. Create a source with the returned `id` as `definitionId` and its connection `configuration` to run that manifest through the control plane.

```sh
API=http://127.0.0.1:8000/api/public/v1
SOURCE_ID=$(curl -sS -X POST "$API/sources" -H 'content-type: application/json' -d '{"name":"Local input","sourceType":"jsonl-file","configuration":{"path":"input.jsonl"}}' | jq -r '.sourceId')
DESTINATION_ID=$(curl -sS -X POST "$API/destinations" -H 'content-type: application/json' -d '{"name":"Local output","destinationType":"jsonl-file","configuration":{"path":"output.jsonl"}}' | jq -r '.destinationId')
CONNECTION_ID=$(curl -sS -X POST "$API/connections" -H 'content-type: application/json' -d "{\"sourceId\":\"$SOURCE_ID\",\"destinationId\":\"$DESTINATION_ID\",\"configurations\":{\"streams\":[{\"name\":\"records\",\"syncMode\":\"incremental_append\"}]}}" | jq -r '.connectionId')
JOB_ID=$(curl -sS -X POST "$API/jobs" -H 'content-type: application/json' -d "{\"connectionId\":\"$CONNECTION_ID\",\"jobType\":\"sync\"}" | jq -r '.jobId')
curl -sS "$API/jobs/$JOB_ID"
```

Create a clear job to remove destination data and reset its saved stream state. Omitting `streamDescriptors` clears every configured stream; pass stream descriptors to clear a selection. TypeScript destinations can provide `clear()`. Other destinations use an empty full-refresh overwrite when they advertise overwrite support. A clear runs as its own job. Create a sync job afterward to backfill the source data:

```sh
CLEAR_JOB_ID=$(curl -sS -X POST "$API/jobs" -H 'content-type: application/json' -d "{\"connectionId\":\"$CONNECTION_ID\",\"jobType\":\"clear\",\"streamDescriptors\":[{\"name\":\"records\"}]}" | jq -r '.jobId')
curl -sS "$API/jobs/$CLEAR_JOB_ID"
```

Create a refresh job to re-read selected incremental streams. `refreshMode` is `remove_records` for incremental append-dedup streams and `retain_records` for incremental append or append-dedup streams. When `streamDescriptors` is omitted, the job selects every configured stream that supports the chosen mode; other configured streams sync normally during the job:

```sh
REFRESH_JOB_ID=$(curl -sS -X POST "$API/jobs" -H 'content-type: application/json' -d "{\"connectionId\":\"$CONNECTION_ID\",\"jobType\":\"refresh\",\"refreshMode\":\"retain_records\",\"streamDescriptors\":[{\"name\":\"records\"}]}" | jq -r '.jobId')
curl -sS "$API/jobs/$REFRESH_JOB_ID"
```

For checkpoints with shared GLOBAL state, select all configured streams to clear or refresh the shared cursor. The runtime checks the selection before changing destination data.

Connections select all discovered streams by default. To choose streams and modes, pass the complete stream selection in `configurations.streams`; the connection syncs the streams in that list:

```json
{
  "sourceId": "<source-id>",
  "destinationId": "<destination-id>",
  "configurations": {
    "streams": [
      { "name": "records", "syncMode": "full_refresh_append" }
    ]
  }
}
```

Supported stream modes include `full_refresh_overwrite`, `full_refresh_append`, `full_refresh_overwrite_deduped`, `incremental_append`, `incremental_deduped_history`, and the update or soft-delete variants advertised by the destination. Stream entries also accept cursor fields, primary keys, selected fields, destination object names, file inclusion options, and ordered mappers.

Field selection supports nested objects, array items, positional tuples with open or bounded tails, local references, `allOf`, and nullable alternatives. Full stream schemas retain conditional, alternative, and cross-field constraints. A change in cursor ownership or a source-managed cursor path pauses the connection for review.

When the source schema is refreshed, newly discovered fields are selected by default. Review field selections when new columns may contain sensitive data.

SQL destinations resolve named columns and type information through local references and `allOf`. Simple nullable alternatives are also supported. Composed columns with ambiguous types can be resolved by supplying an explicit type in the source schema.

Mappers run in array order. The available operations are `hashing`, `encryption`, `field-renaming`, `field-filtering`, and `row-filtering`.
Field mappers update schemas through local references and `allOf`. Schemas with conditional constraints or overlapping alternatives can retain their full structure with row filtering.
For dedup, update, and soft-delete streams, keep every primary-key field available. Field renaming and deterministic hashing preserve key references. The control plane validates key mappings before a sync starts.
When mappings or selected fields change, the connection reports affected streams in `mappingRefreshRequired`. Full-refresh overwrite and append-dedup streams apply the updated configuration on their next successful full sync. For incremental streams and append destinations, clear the affected streams before syncing. Incremental `append_dedup` streams also support a `remove_records` refresh. Successful replacement syncs, clears, and refreshes release the affected streams for syncing.
The following configuration shows how operations run in order.

```json
{
  "name": "records",
  "syncMode": "full_refresh_append",
  "mappers": [
    {
      "name": "row-filtering",
      "config": {
        "conditions": {
          "type": "EQUAL",
          "fieldName": "status",
          "comparisonValue": "active"
        }
      }
    },
    {
      "name": "field-renaming",
      "config": {
        "originalFieldName": "email",
        "newFieldName": "contact_email"
      }
    },
    {
      "name": "hashing",
      "config": {
        "targetField": "contact_email",
        "method": "SHA-256",
        "fieldNameSuffix": "_hashed"
      }
    }
  ]
}
```

For keyed CDC streams, row filters preserve delete and truncate events. An update that stops matching produces a delete for the previous destination row. Live records must include the fields used by the filter, and the source must provide the CDC update timestamp.

AES encryption mapper keys are supplied as hexadecimal strings. The control plane saves each key in the encrypted workspace secret vault and stores an Airbyte-style `_secret` coordinate in the encrypted connection configuration. Connection and job API responses show mapper keys as `**********`; sending that placeholder back in a configuration update preserves the saved key. The sync runtime resolves the key immediately before applying the mapper.

Sources and destinations can use built-in, registered, module, executable, or Docker connectors. Module connectors accept absolute or relative file paths, `file:` URLs, and installed npm package specifiers. Use a connector descriptor such as {"kind":"module","specifier":"/path/to/connector.js"} in the API. Connector operations receive an optional `AbortSignal`; module connectors can observe it to release resources when a running job is cancelled.

The API includes workspace, source, destination, connection, and job listing and detail routes. `POST /jobs` accepts Airbyte's `sync` and `reset` job types; reset jobs clear destination data and saved state while retaining `reset` in job records. Local `clear` and `refresh` jobs remain available for stream-aware workflows. Job responses provide Airbyte's `id`, `startTime`, and `lastUpdatedAt` fields alongside the local job fields. `GET /jobs` supports filters for connection or workspace, job type, status, creation and update time ranges, and ordering by creation or update time. The `reset` filter includes reset and clear jobs. Connections support `PATCH` updates to names, schedules, status, and stream configurations, plus `DELETE` for retiring a connection while preserving its job history. Deleting a source or destination retires its connected pipelines and preserves their job history. Source, destination, and connection listings include retired resources with `includeDeleted=true`. Source and destination specifications and connection checks support connector setup; stream discovery returns source schemas, selectable fields, and destination-compatible sync modes. Sync jobs run in the background; job status includes record and checkpoint counts, and job events provide connector logs and traces. Pending, running, and retrying jobs can be cancelled with `DELETE /jobs/{jobId}`. Running jobs return promptly with `cancelRequestedAt` while the worker stops the connector and preserves acknowledged state. Poll the job until its status becomes `cancelled`. Incremental state is retained per connection between sync jobs; resumable full-refresh state is used for retries within its active job and reset when a new job starts. Streams that replace destination tables restart their full refresh on retry so the replacement contains the complete stream. Append streams can resume from their acknowledged checkpoints.

Set `jobConcurrency` to a whole number from 1 to 256 to run independent connections in parallel. Each SQLite database has one active background runner. PostgreSQL supports multiple runners that coordinate job recovery and restart from the last acknowledged state.

Each checkpoint write verifies that the job attempt is still running. When recovery takes over, the runtime accepts updates from the new attempt and protects its checkpoints from earlier attempts.

Job attempts have a configurable runtime limit through `jobTimeoutMs`, which defaults to 30 days. When an attempt reaches its limit, the runner signals the connector to stop and records a transient failure through the configured retry policy. The limit applies to each attempt, so retries receive a fresh runtime window.

Prometheus can scrape `GET /api/public/v1/metrics` for job and attempt statuses, connection states, queue depth and age, retry wait, worker utilization, records, acknowledged checkpoints, and webhook delivery status.

Clear jobs remove destination data for every configured stream or for the selected `streamDescriptors`. They reset the corresponding saved state and advance those streams' generation metadata as destination work begins. Clear jobs use the same background queue, attempt history, cancellation, and recovery behavior as sync jobs. After a clear succeeds, create a sync job to load the streams again. In-process destinations can implement a native `clear` handler; protocol destinations receive an empty write with the advanced generation IDs. The JSONL destination removes matching records while preserving records from other streams in the same file.

Clear jobs save the selected checkpoint reset before changing the destination. After an interruption, check which destination records remain before restarting the sync. The streams are ready for replay, so an append sync can repeat those records.

The runtime preserves saved checkpoints when a source changes between `STREAM`, `GLOBAL`, and `LEGACY` state formats. To continue with the new format, run a reset for the connection and then start a sync. A reset clears the destination data for the configured streams.

Nonresumable full-refresh streams can run alongside incremental streams with shared checkpoints. For resumable full-refresh streams, use per-stream checkpoints or separate connections to start each new job independently of the incremental cursor.

Deselected streams retain their individual checkpoints. A shared global cursor is supplied to the source with the selected streams’ checkpoints. If a global or legacy cursor advances while a stream is deselected, reset the connection before selecting it again so the stream can be read from the beginning.

Refresh jobs re-read selected incremental streams and preserve the other streams’ checkpoints and generations. `remove_records` advances the minimum generation for append-dedup streams. `retain_records` preserves the existing minimum for append and append-dedup streams. Refresh jobs use the same persisted catalog, state checkpoints, retry policy, attempt history, cancellation, and recovery behavior as sync jobs. The refresh state reset is applied once per job, and retries or recovery continue from the latest acknowledged checkpoint.

When you set a minimum generation, the reader treats rows that omit the generation ID as older rows. Records written during the refresh receive the active generation ID.

Source and destination configurations support partial `PATCH` updates, including nested fields, and full `PUT` replacement. Fields marked `airbyte_secret` in the connector specification are masked as `**********` in API responses; sending that value in a `PATCH` or `PUT` preserves the saved secret. Sources can move to another workspace before connections are attached.

Connector configurations can reference externally managed secrets with Airbyte's `secret_coordinate::` form. Pass an `externalSecretResolver` to `startControlPlane`; it receives the coordinate after prefix removal and the workspace ID, then returns the secret value for the connector operation. Sync and clear operations also pass an optional `AbortSignal` so providers can stop work when a job is cancelled.

```ts
const handle = await startControlPlane({
  externalSecretResolver: async (coordinate, { workspaceId, signal }) =>
    secretProvider.read({ workspaceId, coordinate, signal }),
});
```

For example, a connector configuration can use `"password": "secret_coordinate::warehouse-password"`. The saved configuration keeps the reference while connector operations receive the resolved value. Resolved values are redacted from connector logs and errors.

Sync jobs retain attempt history at `GET /jobs/{jobId}/attempts`, with connector events tagged by attempt number. Configured catalogs receive a connection-wide `sync_id` and independent per-stream `generation_id` values; retries and recovery jobs reuse the same catalog snapshot. Full-refresh syncs advance a stream generation, and overwrite modes advance `minimum_generation_id` to the active generation. The control plane activates the prepared generations after saving the initial state reset. Retries use Airbyte Core defaults: up to five failures before the first record is committed or rejected, and up to ten after records are committed or rejected. Complete failures back off for 10, 30, 90, and 270 seconds; partial failures retry immediately. Retry counts and due times persist in SQLite, so jobs keep their `incomplete` status through the retry delay and resume with the next attempt. Workers remain available for other connections during backoff. Configuration errors stop retries so you can correct the settings. Override these values through the `jobRetryPolicy` option to `startControlPlane`.

Generation and sync IDs can be supplied when a connection is created. Connection edits retain the saved IDs for existing streams.

Refresh jobs read and write the selected streams and preserve other streams’ checkpoints and generations. Selected refreshes and clears require each selected stream to have a unique destination.

Connections accept manual, basic interval, and cron schedules. Cron schedules default to UTC and accept an optional IANA `timeZone`, such as `Etc/GMT-1`. Zones with daylight-saving time follow local clock changes. Quartz schedules skip nonexistent local times and use the later occurrence of a repeated time. Unix schedules shift a time in a spring-forward gap by the clock change and run a repeated autumn time once. Basic timing values include EVERY_1_HOUR, EVERY_2_HOURS, EVERY_3_HOURS, EVERY_4_HOURS, EVERY_6_HOURS, EVERY_8_HOURS, EVERY_12_HOURS, and EVERY_24_HOURS. Scheduled connections start with an immediate sync. The next run is calculated from the last sync start, including manual syncs. When a sync spans a scheduled time, one catch-up sync starts after it finishes. Cancellation advances the schedule from the cancellation time. Schedule recovery reports invalid saved schedules and continues processing other connections. Correcting the saved schedule allows recovery on a later dispatch. On restart or control-plane close, interrupted jobs are recorded as `incomplete` and a recovery job is queued from the last acknowledged state. The runner asks active connectors to stop before recovery. Incremental streams and initialized resumable full-refresh streams using append continue from their checkpoints. Full-refresh streams using overwrite or append-dedup restart so the replacement contains the complete stream. A job interrupted before its initial state reset starts with fresh full-refresh state.

Connections default to Airbyte's `nonBreakingSchemaUpdatesBehavior: "ignore"`, which keeps syncs on the saved schema and makes discovered changes available for review. The Public API accepts and returns `ignore`, `disable_connection`, `propagate_columns`, and `propagate_fully`. The local `schemaChangePolicy` alias remains available with `approve_changes`, `stop_on_change`, `propagate_fields`, and `propagate_all` values. `propagate_fully` (or `propagate_all`) applies new and removed streams plus field additions, removals, and validation changes before sync. `propagate_columns` (or `propagate_fields`) applies field changes and removes streams that disappear from the source, while new streams remain unselected. `ignore` (or `approve_changes`) keeps syncing available streams with the saved schema and makes detected changes ready for review. Streams that return to the source catalog resume automatically. Discover streams and save the connection to apply the refreshed schema. `disable_connection` (or `stop_on_change`) pauses the connection when any schema change is detected. Schema review includes changes to required fields, value constraints, and types. Descriptive metadata can be updated independently. Cursor and active primary-key removals pause connections for review with every policy. Changes to the type or format of an active cursor or destination key, and fields that become optional, also pause the connection for review. Removed streams stop updating while their existing destination data remains available.

### Cron formats

A PostgreSQL worker pool needs at least two connections, one for ownership and one for queries. Stop workers and finish outstanding job and webhook claims before closing a directly managed store. Closing while claims are active reports the active work so it can finish safely.

Custom repositories can implement `onWorkerOwnershipLost(listener)` to signal a lost worker connection immediately. Return a function that removes the listener. When available, `verifyWorkerOwnership` also runs periodically. Webhook receivers can use `x-airbyte-event-id` to deduplicate deliveries after a recovery.

Cron schedules accept `cronDialect` values `quartz` and `unix`. New six-field schedules default to Quartz, where Sunday is 1 and Saturday is 7. Quartz supports weekday ranges, increments, `L`, and `#`, as well as nearest weekdays (`15W`), last-day offsets (`L-2`), and last weekdays (`LW`). An optional seventh field selects years from 1970 through 2099 using values, ranges, and increments. A schedule stops after its final occurrence. Airbyte-style expressions can use `*` for the unused day field, as in `0 0 15 * * MON,TUE`. Five-field schedules use Unix numbering, where Sunday is 0 or 7. Unix also accepts six fields with seconds first. Saved schedules default to Unix format. Select the format in the connection editor or include it in the schedule API payload.

## Connector definitions

Workspace connector definitions let multiple source or destination instances use the same Docker connector image and version. Create a source definition under `/workspaces/{workspaceId}/definitions/sources`:

```json
{
  "name": "Customer API",
  "dockerRepository": "registry.example.com/connectors/source-customer-api",
  "dockerImageTag": "1.0.0",
  "documentationUrl": "https://example.com/connectors/customer-api"
}
```

Create an instance by passing its `definitionId`:

```json
{
  "name": "Production customer API",
  "workspaceId": "<workspace-id>",
  "definitionId": "<definition-id>",
  "configuration": { "api_key": "<api-key>" }
}
```

Destination definitions use `/workspaces/{workspaceId}/definitions/destinations`. Definitions support list, get, update, and delete operations; a definition remains available while a source or destination instance uses it. Updating its image tag changes the image selected for subsequent connector operations.

## Browse the public connector catalog

The control plane reads Airbyte's OSS connector registry by default and caches its metadata for 30 minutes. Browse connectors with `GET /connector_catalog?role=source&search=postgres`; `GET /connector_catalog/{definitionId}` returns the connector specification and image details. Create an instance with its `definitionId` or its short connector name, such as `postgres`. Catalog-backed instances retain the selected image version and connector specification.

The registry accepts responses up to 128 MiB by default. Set `maxResponseBytes` when creating an `AirbyteConnectorRegistry` to select another positive byte limit or `null` for an unlimited response.

Set `AIRBYTE_LOCAL_REGISTRY` to a local registry JSON file or compatible URL, or pass `--connector-registry-url` to `airbyte serve`, `airbyte sync`, or `airbyte actor`. The CLI accepts public connector names directly, for example `airbyte actor source postgres spec` or `airbyte sync --source postgres ...`.

Endpoints are available under the API base URL: GET /health, GET/POST /applications, GET/DELETE /applications/{applicationId}, POST /applications/token, GET/POST /workspaces, GET/PATCH/DELETE /workspaces/{workspaceId}, PUT /workspaces/{workspaceId}/oauthCredentials, GET/POST /tags, GET/PATCH/DELETE /tags/{tagId}, GET /connector_catalog, GET /connector_catalog/{definitionId}, GET/POST /workspaces/{workspaceId}/definitions/sources, GET/PUT/DELETE /workspaces/{workspaceId}/definitions/sources/{definitionId}, GET/POST /workspaces/{workspaceId}/definitions/destinations, GET/PUT/DELETE /workspaces/{workspaceId}/definitions/destinations/{definitionId}, GET/POST /workspaces/{workspaceId}/definitions/declarative_sources, POST /workspaces/{workspaceId}/definitions/declarative_sources/parse, POST /workspaces/{workspaceId}/definitions/declarative_sources/format, GET/PUT/DELETE /workspaces/{workspaceId}/definitions/declarative_sources/{definitionId}, POST /sources/initiateOAuth, GET/POST /sources, GET/PATCH/PUT /sources/{sourceId}, GET /sources/{sourceId}/spec, POST /sources/{sourceId}/check, POST /destinations/initiateOAuth, GET/POST /destinations, GET/PATCH/PUT /destinations/{destinationId}, GET /destinations/{destinationId}/spec, GET /destinations/{destinationId}/catalog, POST /destinations/{destinationId}/check, GET /streams, GET/POST /connections, GET/PATCH/DELETE /connections/{connectionId}, GET/POST /jobs, GET /jobs/{jobId}, DELETE /jobs/{jobId}, GET /jobs/{jobId}/attempts, and GET /jobs/{jobId}/events. Create sync, reset, clear, and refresh jobs with `POST /jobs` by setting `jobType` to `"sync"`, `"reset"`, `"clear"`, or `"refresh"`. Tags are scoped to a workspace; `GET /tags?workspaceIds=<id1>,<id2>` filters the list. Enter six hexadecimal digits with an optional leading `#`. The API returns the six digits in uppercase.

Create or update connections with `tagIds`; connection responses include each assigned tag’s ID, name, color, and workspace. Workspaces support up to 100 tags, connections support up to 10 tags, and tag names can contain up to 30 characters. The workbench supports assigning tags during connection creation, editing assignments, and filtering connections by tag.


## Run protocol commands

The built-in connector can be exercised through the same command interface used by connector images:

```sh
node dist/cli.js actor source jsonl-file spec
node dist/cli.js actor source jsonl-file check --config source.json
node dist/cli.js actor source jsonl-file discover --config source.json
node dist/cli.js actor source jsonl-file read --config source.json --catalog configured-catalog.json --state .airbyte-state.json
node dist/cli.js actor destination <connector> discover --config destination.json
node dist/cli.js actor destination jsonl-file write --config destination.json --catalog configured-catalog.json < messages.jsonl
```

Destinations can optionally implement `discover(config)` to emit a `DESTINATION_CATALOG` message. The control plane exposes that result at `GET /destinations/{destinationId}/catalog`. Each protocol message is one JSON object per line. Actor logs and runtime errors go to standard error, while protocol messages go to standard output.

## Create a connector

Implement the source or destination interface and export an instance, class, or factory from an ES module. A source can be invoked directly through the protocol runner:

```ts
import { runSourceActor, type AirbyteSource } from 'airbyte-typescript';

declare const source: AirbyteSource;
await runSourceActor(source, process.argv.slice(2));
```

Source `read()` methods receive the last acknowledged state messages as a list. Stream state is kept independently for each stream descriptor; global and legacy state are stored as complete snapshots.

`ConnectorStateManager` reads stream, global, and legacy state and creates state messages for source checkpoints.
Null stream and legacy state values clear their corresponding checkpoints.

Destinations can implement `destinationObjectKey(stream, config)` to identify the physical target of a routed stream. Return the same key for streams that share a destination object. Selected refreshes and clears use these keys to preserve other streams’ data.

Use a connector module path with `airbyte actor source ./dist/source.js spec`, or pass the module to `airbyte sync`.

## Build an HTTP source

The HTTP source kit provides request authentication, pagination hooks, response extraction, retry handling, and incremental cursor checkpoints. Define streams as TypeScript values and export the source instance from your connector module:

```ts
import { AIRBYTE_PROTOCOL_VERSION } from 'airbyte-typescript';
import {
  ApiKeyAuthenticator,
  HttpApiSource,
  HttpStream,
} from 'airbyte-typescript/connectors/http';

const customers = new HttpStream({
  name: 'customers',
  url: ({ config }) => {
    const baseUrl = config.api_base_url;
    if (typeof baseUrl !== 'string') throw new Error('api_base_url is required');
    return new URL('/v1/customers', baseUrl);
  },
  jsonSchema: {
    type: 'object',
    properties: {
      id: { type: 'string' },
      updated_at: { type: 'string', format: 'date-time' },
    },
  },
  cursorField: ['updated_at'],
  recordsPath: ['data'],
  requestParams: ({ streamState, nextPageToken }) => ({
    ...(typeof streamState.updated_at === 'string'
      ? { updated_after: streamState.updated_at }
      : {}),
    ...(typeof nextPageToken?.cursor === 'string'
      ? { cursor: nextPageToken.cursor }
      : {}),
  }),
  nextPageToken: (body) => {
    if (typeof body !== 'object' || body === null || Array.isArray(body)) return undefined;
    const cursor = (body as Record<string, unknown>).next_cursor;
    return typeof cursor === 'string' && cursor.length > 0 ? { cursor } : undefined;
  },
});

export const source = new HttpApiSource({
  specification: {
    protocol_version: AIRBYTE_PROTOCOL_VERSION,
    connectionSpecification: {
      type: 'object',
      required: ['api_base_url', 'api_key'],
      properties: {
        api_base_url: { type: 'string', format: 'uri' },
        api_key: { type: 'string', airbyte_secret: true },
      },
    },
  },
  authenticator: new ApiKeyAuthenticator('api_key', 'X-API-Key'),
  streams: [customers],
});
```

Use `HttpStream` callbacks to shape request URLs, headers, query parameters, response records, and page tokens. `OffsetIncrementPagination`, `PageIncrementPagination`, and `CursorPagination` cover common API paging patterns, with callbacks available for custom rules. The `streamState` context is the checkpoint loaded at the start of the sync; `currentState` tracks cursor progress as records are read. `HttpClient` retries transient responses with exponential backoff and uses `Retry-After` for retryable requests. Long retry waits remain cancellable and respect the configured retry limits. Set `timeoutMs` to at most 2147483647 milliseconds.

`retryMaxDelayMs` caps the generated exponential backoff. A server’s `Retry-After` value takes precedence, subject to the retry budget.

Incremental HTTP streams advance their cursor after each complete slice by default. Set `checkpointOnSliceComplete` to `false` when the API guarantees cursor order across the entire slice and earlier checkpoints are useful for long reads. Early checkpoints advance after each complete group of equal cursor values. Pagination replays and split windows retain the last completed checkpoint until the remaining records are read. Query-property merges preserve the types of composite key values, including zero, false, and empty strings.

HTTP 429 responses use the `RATE_LIMITED` action by default. Each rate limited attempt emits a `RUNNING` stream status trace with the `RATE_LIMITED` reason, then retries within the configured retry count, time limit, and backoff settings. Response filters can use `RATE_LIMITED` for other status codes or API-specific responses.

Response filters can set `failure_type` to classify a failed request as `system_error`, `config_error`, or `transient_error`. Default HTTP mappings classify authentication failures as configuration errors and retryable service failures as transient errors.

Declarative error handlers support exponential and constant backoff, header-based waits, and response-based waits. Constant backoff accepts `jitter_range_in_seconds`, which adds a random delay from zero through twice the configured range. `WaitTimeFromResponse` can read a duration from the JSON response or headers, such as `{{ response.retry_after_seconds }}` or `{{ headers['retry-after'] }}`. A positive finite response expression selects this strategy; later strategies determine delays for other values. Set `max_waiting_time_in_seconds` to cap response-based waits; a computed delay at or above the cap ends the sync attempt with a transient error.

Use `OAuth2Authenticator` for refresh-token or client-credentials grants. It requests form-encoded tokens, caches them per connector configuration, refreshes them before expiry, and coalesces concurrent refreshes. Set `onTokenRefreshed` to persist updated refresh tokens for providers that rotate them:

```ts
import { OAuth2Authenticator } from 'airbyte-typescript/connectors/http';

const authenticator = new OAuth2Authenticator({
  tokenUrl: 'https://auth.example.com/oauth/token',
  clientIdField: 'client_id',
  clientSecretField: 'client_secret',
  refreshTokenField: 'refresh_token',
  scopes: ['customers:read'],
  onTokenRefreshed: async (tokens) => saveCredentialTokens(tokens),
});
```

The default grant is `refresh_token`; set `grantType: 'client_credentials'` for service accounts. `clientAuthentication` accepts `request_body`, `basic_auth_header`, or `none`. Token response fields default to `access_token`, `refresh_token`, and `expires_in`, and can be customized. `refreshSkewMs` defaults to 60 seconds. The update callback receives `expiresAt` as a Unix timestamp in milliseconds.

Declarative HTTP response filters can use `REFRESH_TOKEN_THEN_RETRY` for APIs that reject an expired access token. The HTTP client refreshes an OAuth token once for the request and retries with the current token. Other authenticators retain the configured retry behavior.

```yaml
error_handler:
  type: DefaultErrorHandler
  response_filters:
    - type: HttpResponseFilter
      action: REFRESH_TOKEN_THEN_RETRY
      http_codes: [401]
```

## Sync Facebook Marketing

Use the built-in `facebook-marketing` source with a Meta system-user access token and one or more numeric ad account IDs:

```json
{
  "account_ids": ["1234567890"],
  "credentials": {
    "auth_type": "Service",
    "access_token": "<META_SYSTEM_USER_TOKEN>"
  },
  "start_date": "2025-01-01T00:00:00Z",
  "api_version": "v27.0"
}
```

The token needs the `ads_read`, `ads_management`, and `business_management` permissions, and each ad account must be assigned to its system user. Run the source through the normal actor command:

```sh
node dist/cli.js actor source facebook-marketing spec
node dist/cli.js actor source facebook-marketing discover --config facebook-marketing.json
```

The source exposes `activities`, `ad_account`, `ad_creatives`, `ad_creatives_from_ads`, `ad_sets`, `ads`, `campaigns`, `custom_audiences`, `custom_conversions`, `images`, and `videos`, plus 20 preset Ads Insights reports. Incremental cursors are maintained independently for each ad account, and Insights reports use asynchronous jobs with a 28-day lookback by default.

Add custom report streams with fields, breakdowns, and action breakdowns:

```json
{
  "custom_insights": [
    {
      "name": "purchase_by_country",
      "level": "ad",
      "fields": ["impressions", "spend", "actions"],
      "breakdowns": ["country"],
      "action_breakdowns": ["action_type"]
    }
  ]
}
```

## Sync TikTok Marketing

Use the built-in `tiktok-marketing` source with a production OAuth access token, application ID, and secret:

```json
{
  "credentials": {
    "auth_type": "oauth2.0",
    "app_id": "<TIKTOK_APP_ID>",
    "secret": "<TIKTOK_APP_SECRET>",
    "access_token": "<TIKTOK_ACCESS_TOKEN>"
  },
  "start_date": "2025-01-01",
  "attribution_window": 3,
  "report_granularity": 30
}
```

Set `credentials.advertiser_id` to sync one advertiser. When it is omitted, the source discovers the advertisers available to the token. Use `auth_type: "sandbox_access_token"` with an advertiser ID and access token to connect to TikTok's sandbox environment. Production credentials expose 16 streams; sandbox credentials expose the streams available in that environment.

The source includes advertiser, campaign, ad group, ad, and audience records; hourly, daily, and lifetime reports; and country breakdown reports. Incremental report streams retain advertiser-specific cursors and use the attribution window to capture updated metrics. Campaign checkpoints also track each buying type. Existing advertiser-only campaign checkpoints replay once to populate the new cursors. Incremental reads include records at the saved timestamp.

Run the source through the actor command.

```sh
node dist/cli.js actor source tiktok-marketing spec
node dist/cli.js actor source tiktok-marketing discover --config tiktok-marketing.json
```

## Sync Amazon Ads

Use the built-in `amazon-ads` source with Login with Amazon client credentials and an Amazon Ads refresh token:

```json
{
  "client_id": "<AMAZON_ADS_CLIENT_ID>",
  "client_secret": "<AMAZON_ADS_CLIENT_SECRET>",
  "refresh_token": "<AMAZON_ADS_REFRESH_TOKEN>",
  "region": "NA",
  "start_date": "2026-01-01",
  "look_back_window": 3
}
```

Select `NA`, `EU`, or `FE` for the account region. Optional `profiles` and `marketplace_ids` narrow the advertisers included in a sync. The source provides 59 streams across seller and vendor profiles, Sponsored Products, Sponsored Brands and Sponsored Display entities, recommendations, Attribution, and summary or daily reports. Report windows use the dates available from Amazon Ads and update incrementally with a configurable lookback.

Run the source through the actor command:

```sh
node dist/cli.js actor source amazon-ads spec
node dist/cli.js actor source amazon-ads discover --config amazon-ads.json
```

## Sync Amazon Seller Partner

Use the built-in `amazon-seller-partner` source with your Login with Amazon app credentials, refresh token, marketplace region, and Seller or Vendor account type:

```json
{
  "aws_environment": "PRODUCTION",
  "region": "US",
  "account_type": "Seller",
  "lwa_app_id": "<LWA_CLIENT_ID>",
  "lwa_client_secret": "<LWA_CLIENT_SECRET>",
  "refresh_token": "<AMAZON_REFRESH_TOKEN>",
  "replication_start_date": "2026-01-01T00:00:00Z",
  "period_in_days": 90
}
```

Choose a marketplace region such as `US`, `DE`, `GB`, or `JP`. The source provides Seller and Vendor API streams, asynchronous reports, and incremental date windows. XML reports retain element and attribute values as text, including leading zeros. XML decoding follows the document encoding and defaults to UTF-8. Optional report settings include Seller/Vendor selection, report options, financial event window size, PII access, and inbound shipment ranges.

Run the source through the actor command:

```sh
node dist/cli.js actor source amazon-seller-partner spec
node dist/cli.js actor source amazon-seller-partner discover --config amazon-seller-partner.json
```

## Run a declarative HTTP source

Declarative authentication supports API keys, bearer and basic credentials, OAuth, JWT, config-selected authentication, custom TypeScript authenticators, quota-aware multi-token rotation, modern session-token flows, and legacy session-token flows.

`HttpClient` reads HTTP responses up to 128 MiB by default. Set `maxResponseBytes` in the client or request options to another positive byte limit, or use `null` for large streamed responses and report downloads. Declarative `HttpRequester` supports `connect_timeout_in_seconds` and `read_timeout_in_seconds` for separate connection and response-read limits; set `max_response_size_bytes` to another positive byte limit or `null` for an unlimited response. `AsyncRetriever.download_requester` and `FileUploader` requester bodies use their decoder and file-size policies by default; set `max_response_size_bytes` to apply an HTTP-layer limit. `use_tcp_keepalive: true` enables TCP keepalive with a 60-second initial probe delay.

Run a YAML manifest directly as a source connector. The manifest runtime supports `DeclarativeSource`, config-driven `ConditionalStreams`, `SimpleRetriever`, `AsyncRetriever`, `HttpRequester`, `HTTPAPIBudget` policies, `QueryProperties`, `RecordSelector`, `DpathExtractor`, `CombinedExtractor`, `CustomRecordExtractor`, `CustomRecordFilter`, `DynamicSchemaLoader`, `ConcurrencyLevel`, `CustomSchemaLoader`, `CustomSchemaNormalization`, config normalization rules and custom validation, `CustomStateMigration`, `LegacyToPerPartitionStateMigration`, `CustomDecoder`, `CustomPaginationStrategy`, `CustomBackoffStrategy`, `CustomErrorHandler`, `RecordExpander`, dynamic streams with `ConfigComponentsResolver`, `ParametrizedComponentsResolver`, or `HttpComponentsResolver`, state-delegated templates for dynamic streams, `CheckStream` and `CheckDynamicStream`, API key, bearer, basic, OAuth, and JWT authentication, page/offset/cursor pagination, `DatetimeBasedCursor`, `IncrementingCountCursor`, `SyncTokenCursor`, `RecordFilter`, config-driven `ListPartitionRouter` partitions, parent-derived `SubstreamPartitionRouter` partitions, deduplicated `UnionPartitionRouter` partitions, `GroupingPartitionRouter` batches, custom TypeScript `CustomPartitionRouter` components, inline, file-backed, dynamically generated, and custom JSON schemas, and ordered `AddFields`, `RemoveFields`, `KeysToLower`, `KeysToSnakeCase`, `KeysReplace`, `FlattenFields`, `DpathFlattenFields`, and `CustomTransformation` transformations. Custom partition router classes stream slices and can supply request parameters, headers, form fields, or JSON body fields. Custom backoff classes compute retry delays from an HTTP response or request error and the current attempt. Custom error handler classes choose response actions from an HTTP response or request error, set retry limits, and can compute retry delays. `ConditionalStreams` adds its contained streams when its Jinja condition evaluates to true for the connector configuration. `DatetimeBasedCursor` supports formatted cursor values, start and end request bounds, lookback windows, local range filtering, stepped windows using `step` with `cursor_granularity`, and calendar clamping by day, week, or month; its default format is ISO 8601 with fractional seconds. Weekly clamping uses the weekday named by `target_details.weekday`. Partitioned streams can use `global_substream_cursor` to keep one cursor across partitions, checkpoint it when the stream completes, and retain a lookback equal to the previous sync duration. `SyncTokenCursor` sends opaque tokens through request parameters, headers, JSON bodies, or form bodies and checkpoints them after pagination completes. Async streams create jobs, poll their status, resolve download targets, and download results through the same pagination and record-selection flow. `SimpleRetriever.decoder` and async `download_decoder` support JSON, XML, CSV, JSON Lines, line-oriented text with `IterableDecoder`, nested Gzip, `ZipfileDecoder`, and `JsonItemsDecoder` for streaming nested JSON arrays with cursor-compatible response context. The runtime also accepts a decoder under `HttpRequester` for manifests that use that earlier placement. Filter expressions can read records, configuration, request tokens, and stream slices; `transform_before_filtering` controls whether stream transformations run before the filter. Partition values are available through `stream_partition`, can be injected into request parameters or headers, and retain independent incremental cursors. Grouped partition arrays can be sent in JSON bodies or encoded as repeated query parameters. Parent records are streamed into child partitions, and parent `extra_fields` are available through `stream_slice.extra_fields`. A parent can be read as a dependency when the selected catalog includes its child. Union routers normalize child values under one partition field and expose other slice values through `stream_slice.extra_fields`. Added fields support nested paths, record/config/partition interpolation, and string, number, integer, or boolean value types. Local `$ref` definitions and inline stream schemas are supported.

Declarative checks (`CheckStream` and `CheckDynamicStream`) support check-only `config_overrides`, applied after config normalization and validated against the connector specification. `CheckStream` can check named streams and selected generated streams with `dynamic_streams_check_configs`.

Manifest interpolation supports an Airbyte-compatible Jinja expression subset with property and index access, literals, arithmetic and boolean operators, conditional expressions, tests, and common filters such as `default`, `map`, `selectattr`, `regex_search`, `regex_replace`, `base64encode`, `hash`, and `hmac`. Airbyte macros include `now_utc`, `today_utc`, `today_with_timezone`, `timestamp`, `str_to_datetime`, `day_delta`, `duration`, `format_datetime`, `sanitize_url`, `camel_case_to_snake_case`, and `generate_uuid`. A value made entirely from one `{{ ... }}` expression retains its result type. Expressions embedded in a larger string render as text.

Attribute filters accept paths such as `map(attribute='account.id')` and `sort(attribute='account.name,created_at')`. The Airbyte `string` filter serializes non-string values as JSON text. `regex_search` returns the first capture group, and `regex_replace` supports Python-style group references. `sanitize_url` encodes a URL component for a query, while Jinja's `urlencode` also accepts mappings and key-value pairs.

`stream_interval` and `stream_partition` refer to `stream_slice`, including cursor boundaries and partition fields. Parent values are available through `stream_slice.extra_fields` and `stream_slice._partition.extra_fields`.

`HttpRequester` appends `path` to `url_base` even when `path` starts with `/`. An empty path or `/` uses the base URL as configured.

### Typed request bodies

`HttpRequester.request_body` supports `RequestBodyPlainText`, `RequestBodyUrlEncodedForm`, `RequestBodyJsonObject`, and `RequestBodyGraphQL`. Jinja templates in each body value use the normal request context. Plain text is sent as-is, form fields use URL encoding, and JSON and GraphQL values are sent as JSON. Existing `request_body_json` and `request_body_data` configurations continue to work.

JSON request mappings interpolate keys and nested values. Python literal strings such as `'{"property": "object"}'` become JSON objects, and null-valued mapping entries are omitted.

```yaml
requester:
  type: HttpRequester
  url: https://api.example.com/graphql
  http_method: POST
  request_body:
    type: RequestBodyGraphQL
    value:
      query: |
        query Records($after: String) {
          records(after: $after) { id updated_at }
        }
      variables:
        after: "{{ next_page_token['cursor'] }}"
```

Connector-local `CustomRetriever` and `CustomRequester` classes and opt-in `HttpRequester.use_cache` response caching are also available. A stream can use `CustomRetriever` as its `retriever` to read records through TypeScript code while retaining the runtime's configured transformations, cursor updates, and checkpoints. Each `readRecords(context)` call receives the stream slice, schema, sync mode, cursor field, current stream state, and abort signal, and returns an iterable or async iterable of record objects. A retriever can provide `check(context)` for connection checks. The default check reads one record to confirm access.

YAML manifests support `CustomRequester` in simple and async requester slots. Custom requester classes can implement `getUrl`, `getMethod`, `getRequestParams`, `getRequestHeaders`, `getRequestBodyData`, and `getRequestBodyJson` to build each request from stream and page context. The shared HTTP runtime applies configured authenticators, error handlers, retries, and pagination to those requests.

Dynamic streams build one stream for each resolved component value. `ConfigComponentsResolver` reads component values from connector configuration and can combine multiple `StreamConfig` sources. `ParametrizedComponentsResolver` uses a manifest-defined list, while `HttpComponentsResolver` retrieves its values through a declarative retriever. Component mappings can fill stream names and requester fields, read `config`, `components_values`, `stream_slice`, and `stream_template_config`, and target nested or wildcard paths.

```yaml
type: DeclarativeSource
check:
  type: CheckDynamicStream
  stream_count: 1
streams: []
dynamic_streams:
  - type: DynamicDeclarativeStream
    name: configured_tables
    stream_template:
      type: DeclarativeStream
      name: placeholder
      json_schema:
        type: object
        additionalProperties: true
      retriever:
        type: SimpleRetriever
        requester:
          type: HttpRequester
          url_base: https://api.example.com
          path: /v1/placeholder
        record_selector:
          type: RecordSelector
          extractor:
            type: DpathExtractor
            field_path: [data]
    components_resolver:
      type: ConfigComponentsResolver
      stream_config:
        type: StreamConfig
        configs_pointer: [streams]
      components_mapping:
        - type: ComponentMappingDefinition
          field_path: [name]
          value: "{{ components_values.name }}"
          value_type: string
        - type: ComponentMappingDefinition
          field_path: [retriever, requester, path]
          value: "{{ components_values.path }}"
          value_type: string
```

Provide the matching `streams` array in connector configuration. A `StateDelegatingStream` template uses its full refresh branch before state exists, then its incremental branch. `api_retention_period` returns a saved datetime cursor to full refresh when it passes the API retention window. `CheckDynamicStream.stream_count` selects how many generated streams are checked for availability.

`QueryProperties` supplies a static list or endpoint-derived list of fields to request. A `JsonSchemaPropertySelector` can limit the fields to those selected in the configured catalog. `PropertyChunking` splits the list by property count or encoded character length, includes shared fields in each chunk, and combines records using a configurable `GroupByKeyMergeStrategy` (default key `id`). A QueryProperties object nested under `request_parameters` automatically fills that parameter with a comma-separated list.

```yaml
requester:
  type: HttpRequester
  url_base: https://api.example.com
  path: /v1/records
  request_parameters:
    fields:
      type: QueryProperties
      property_list: [id, name, updated_at, status, owner]
      always_include_properties: [id]
      property_selector:
        type: JsonSchemaPropertySelector
      property_chunking:
        type: PropertyChunking
        property_limit_type: property_count
        property_limit: 3
        record_merge_strategy:
          type: GroupByKeyMergeStrategy
          key: id
```

For endpoint-derived fields, set `property_list` to a `PropertiesFromEndpoint` object with its own `SimpleRetriever` and `property_field_path`.

```yaml
version: 1.0.0
type: DeclarativeSource
check:
  type: CheckStream
  stream_names: [users]
streams:
  - type: DeclarativeStream
    name: users
    primary_key: [id]
    transformations:
      - type: AddFields
        fields:
          - type: AddedFieldDefinition
            path: [region]
            value: "{{ stream_partition['region'] }}"
            value_type: string
      - type: RemoveFields
        field_pointers:
          - [internal_metadata]
    incremental_sync:
      type: DatetimeBasedCursor
      cursor_field: updated_at
      start_datetime: "2024-01-01T00:00:00Z"
      start_time_option:
        type: RequestOption
        inject_into: request_parameter
        field_name: updated_since
    schema_loader:
      type: InlineSchemaLoader
      schema:
        type: object
        properties:
          id: { type: string }
          updated_at: { type: string, format: date-time }
          region: { type: string }
    retriever:
      type: SimpleRetriever
      partition_router:
        type: ListPartitionRouter
        cursor_field: region
        values: [north, south]
        request_option:
          type: RequestOption
          inject_into: request_parameter
          field_name: region
      requester:
        type: HttpRequester
        url_base: https://api.example.com
        path: /v1/users
        authenticator:
          type: BearerAuthenticator
          api_token: "{{ config['api_token'] }}"
      record_selector:
        type: RecordSelector
        extractor:
          type: DpathExtractor
          field_path: [data]
      paginator:
        type: DefaultPaginator
        page_size_option:
          type: RequestOption
          inject_into: request_parameter
          field_name: limit
        page_token_option:
          type: RequestOption
          inject_into: request_parameter
          field_name: offset
        pagination_strategy:
          type: OffsetIncrement
          page_size: 100
          inject_on_first_request: true
spec:
  type: Spec
  connection_specification:
    type: object
    required: [api_token]
    properties:
      api_token:
        type: string
        airbyte_secret: true
    additionalProperties: false
```

Save this as `source.yaml`, then use it as the source argument for `sync` or `actor`:

```sh
airbyte actor source ./source.yaml spec
airbyte sync --source ./source.yaml --source-config source.json \
  --destination jsonl-file --destination-config destination.json
```

Manifest templates resolve `config` fields in URLs, headers, query parameters, and request bodies. The same HTTP runtime handles pagination and emits incremental cursor state for configured `DatetimeBasedCursor` streams.

`DefaultPaginator.page_size_option` and `page_token_option` can inject into query parameters, headers, form bodies, and JSON bodies. Use `field_path` to place page size or tokens at a nested JSON path. A `RequestPath` page token follows the URL returned by the API, and manifests can also use request templates that read `next_page_token` directly.

`PageIncrement` starts at `start_from_page` (zero by default). Set `inject_on_first_request: true` to include that value in the first request; the default leaves the first request on the API's default page. `OffsetIncrement` can include an explicit zero offset on the first request with the same option.

`SimpleRetriever.page_size_reduction` retries a rejected page with a smaller page size. `REDUCE_PAGE_SIZE` response filters select the responses that trigger reduction. The reducer keeps its size per partition; `reset_policy: AFTER_SUCCESSFUL_PAGE` restores the configured size after each successful page. Offset and cursor pagination both retain the current page token while the request is retried.

```yaml
retriever:
  type: SimpleRetriever
  page_size_reduction:
    type: PageSizeReduction
    reduction_factor: 2
    minimum_page_size: 1
    max_attempts: 5
    backoff_seconds: 0.5
    reset_policy: NEVER
  requester:
    type: HttpRequester
    url_base: https://api.example.com
    path: /v1/events
    error_handler:
      type: DefaultErrorHandler
      response_filters:
        - type: HttpResponseFilter
          action: REDUCE_PAGE_SIZE
          http_codes: [413]
  record_selector:
    type: RecordSelector
    extractor:
      type: DpathExtractor
      field_path: [data]
  paginator:
    type: DefaultPaginator
    page_size_option:
      type: RequestOption
      inject_into: request_parameter
      field_name: limit
    page_token_option:
      type: RequestOption
      inject_into: request_parameter
      field_name: offset
    pagination_strategy:
      type: OffsetIncrement
      page_size: 1000
```

### Pagination reset

`SimpleRetriever.pagination_reset` restarts pagination when a requester response filter returns `RESET_PAGINATION`. `RESET` begins again with the paginator's initial token and allows one same-slice replay. `SPLIT_USING_CURSOR` restarts from the latest emitted cursor inside a `DatetimeBasedCursor` range, so records should arrive in ascending cursor order. `limits.number_of_records` can trigger a reset after a page pass reaches the configured count; pair record limits with a selector that keeps every record.

```yaml
retriever:
  type: SimpleRetriever
  pagination_reset:
    type: PaginationReset
    action: SPLIT_USING_CURSOR
    limits:
      type: PaginationResetLimits
      number_of_records: 10000
  requester:
    type: HttpRequester
    url_base: https://api.example.com
    path: /v1/events
    error_handler:
      type: DefaultErrorHandler
      response_filters:
        - type: HttpResponseFilter
          action: RESET_PAGINATION
          http_codes: [409]
  record_selector:
    type: RecordSelector
    extractor:
      type: DpathExtractor
      field_path: [data]
incremental_sync:
  type: DatetimeBasedCursor
  cursor_field: updated_at
  start_datetime: "2024-01-01T00:00:00Z"
```

### Request window splitting

`SimpleRetriever.request_window_splitting` handles API responses selected by `SPLIT_REQUEST_WINDOW` by dividing a datetime cursor range at `cursor_granularity` and reading each child range from the paginator's initial token. `min_split_window` sets a larger floor when the API benefits from fewer, broader requests, and `failure_message` can add API-specific recovery guidance. Cursor boundaries should be sent with each request so every child narrows the API query.

```yaml
retriever:
  type: SimpleRetriever
  request_window_splitting:
    type: RequestWindowSplitting
    min_split_window: PT1H
    failure_message: Narrow the selected fields to reduce the response size.
  requester:
    type: HttpRequester
    url_base: https://api.example.com
    path: /v1/events
    error_handler:
      type: DefaultErrorHandler
      response_filters:
        - type: HttpResponseFilter
          action: SPLIT_REQUEST_WINDOW
          http_codes: [413]
  record_selector:
    type: RecordSelector
    extractor:
      type: DpathExtractor
      field_path: [data]
incremental_sync:
  type: DatetimeBasedCursor
  cursor_field: updated_at
  cursor_granularity: PT1M
  start_datetime: "2024-01-01T00:00:00Z"
  start_time_option:
    type: RequestOption
    inject_into: request_parameter
    field_name: start_time
  end_time_option:
    type: RequestOption
    inject_into: request_parameter
    field_name: end_time
```

### HTTP response decoding

Set `use_cache: true` on an `HttpRequester` to reuse successful HTTP 200 GET and HEAD responses for the same request. Responses are kept in memory by default. Set `REQUEST_CACHE_PATH` to a writable directory to store and reuse them in SQLite across source instances.
Parent stream requesters use caching by default within a stream build. Set `use_cache: false` to opt out for a parent. Concurrent requests for the same cached response share a single fetch.
Cached responses honor explicit `Cache-Control: max-age` and `Expires` deadlines. For responses with an open-ended freshness period, reuse continues until the cache is cleared. Fetch cache modes can request a reload, bypass storage, or use a stored response explicitly.
The cache stores responses up to 16 MiB each. Memory retains up to 256 entries or 64 MiB, and SQLite retains up to 4,096 entries or 256 MiB, evicting least-recently-used responses as needed.

Set `type: XmlDecoder` on `SimpleRetriever.decoder` for regular responses or `AsyncRetriever.download_decoder` for downloaded files. The decoder preserves the document root as an object, keeps element and attribute values as strings, prefixes attributes with `@`, represents mixed text under `#text`, and collects repeated child elements into arrays.

```yaml
retriever:
  type: SimpleRetriever
  requester:
    type: HttpRequester
    url_base: https://api.example.com
    path: /v1/users.xml
  decoder:
    type: XmlDecoder
```

`IterableDecoder` streams newline-separated text as one `{record: "..."}` object per line. Use `DpathExtractor` with an empty `field_path` to keep the decoded object as the record.

`ZipfileDecoder` parses each file in a ZIP response with a selected parser such as `CsvDecoder`, `JsonDecoder`, `JsonlDecoder`, or `GzipDecoder`. Total extracted data is capped at 1 GiB by default; set `max_uncompressed_size_bytes` to choose another bound.

```yaml
decoder:
  type: ZipfileDecoder
  max_uncompressed_size_bytes: 536870912
  decoder:
    type: CsvDecoder
    delimiter: ","
```

### Expanding nested records

Add a `RecordExpander` to a `DpathExtractor` to emit one record for each item in a nested array. Paths can use `*` to expand matching arrays. `remain_original_record` embeds the source record under `original_record`; `parent_fields` copies selected parent values into each item; `merge_parent` combines parent fields with each item; and `on_no_records: emit_parent` keeps the parent when the configured path returns an empty collection.

`truncation_indicator_path` can identify an API flag that marks a partial embedded list. When it is truthy, `truncated_list_retriever` fetches the complete list with a nested `SimpleRetriever` or connector-local `CustomRetriever`. Request templates can read the parent as `stream_slice.parent_record`, enclosing `$parameters` are inherited, and a nested paginator reads every page. An empty response falls back to expanding the embedded items. A response shorter than the sibling `total_count` produces a warning.

```yaml
record_selector:
  type: RecordSelector
  extractor:
    type: DpathExtractor
    field_path: [data]
    record_expander:
      type: RecordExpander
      expand_records_from_field: [line_items]
      truncation_indicator_path: [line_items_has_more]
      truncated_list_retriever:
        type: SimpleRetriever
        requester:
          type: HttpRequester
          url_base: https://api.example.com
          path: /v1/orders/{{ stream_slice.parent_record.id }}/line-items
        record_selector:
          type: RecordSelector
          extractor:
            type: DpathExtractor
            field_path: [data]
        paginator:
          type: DefaultPaginator
          page_size_option:
            type: RequestOption
            inject_into: request_parameter
            field_name: limit
          page_token_option:
            type: RequestOption
            inject_into: request_parameter
            field_name: offset
          pagination_strategy:
            type: OffsetIncrement
            page_size: 100
            inject_on_first_request: true
      parent_fields:
        - type: ParentFieldPath
          parent_path: [order_id]
          record_path: [order_id]
```

`CustomRetriever` loads an exported class from a connector-local module through `class_name`. Its constructor receives `parameters`, `configuration`, `streamName`, and `baseDirectory`; implement `readRecords(context)` to return an iterable or async iterable. The context provides `streamSlice`, `recordsSchema`, the current `syncMode`, `cursorField`, `streamState`, and the abort signal when one is available. For a stream retriever, the runtime applies standard cursor updates, configured record transformations, and checkpoints to the returned records. The context also provides `streamSlice.parent_record` when the stream uses a parent router.

The built-in Notion `BlocksRetriever` uses the manifest's requester, paginator, and record filter. It emits children before parents, includes parent sequence numbers, and supports block hierarchies up to 30 levels deep. The bundled stream uses a global cursor and checkpoints after all hierarchies are read. Custom manifests can use per-page cursors to checkpoint completed pages independently.

### Record transformations

Use `KeysToLower` to lowercase top-level field names, `KeysToSnakeCase` to transliterate field names to ASCII snake case in nested objects, and `KeysReplace` to replace key text throughout nested objects. The `old` and `new` strings can read config, record, and stream-slice values. `FlattenFields` combines nested fields into dot-separated names and flattens array items into index paths by default; set `flatten_lists: false` to keep arrays together.

```yaml
transformations:
  - type: KeysToLower
  - type: KeysToSnakeCase
  - type: KeysReplace
    old: " "
    new: "_"
  - type: FlattenFields
```

`DpathFlattenFields` copies fields from a selected path to the top level. Add a `KeyTransformation` with `prefix` or `suffix` to rename copied fields. Set `delete_origin_value: true` to remove the source path, or `replace_record: true` to use the extracted object as the record.

```yaml
transformations:
  - type: DpathFlattenFields
    field_path: [data, "*"]
    key_transformation:
      type: KeyTransformation
      prefix: "data_"
```

`CustomTransformation` loads an exported class from a connector-local JavaScript module. Set `class_name` to `source_<name>.<module>.<ClassName>`, then implement `transform(record, context)`. The class constructor receives `parameters`, `configuration`, `streamName`, and `baseDirectory`; the transform context provides configuration, stream state, partition values, and the stream slice.

```yaml
transformations:
  - type: CustomTransformation
    class_name: source_example.transforms.NormalizeRecord
    $parameters:
      field_name: normalized_name
```

Stream discovery can include custom transformations. Their implementations are required when records are transformed, and the runtime identifies the component by name. Configuration transformations and schema loaders can be required during discovery.

`CustomRecordExtractor`, `CustomRecordFilter`, `CustomSchemaLoader`, and `CustomSchemaNormalization` load connector-local classes with the same `class_name` and constructor pattern. Extractors implement `extractRecords(body, response, context)` and return an iterable of records. Filters implement `filterRecords(records, context)` and receive the selected page records. Schema loaders implement synchronous `getJsonSchema()` and return a JSON schema; their constructors receive `parameters`, `configuration`, `streamName`, and `baseDirectory`. Normalizers implement `transform(record, schema)` and may mutate the record or return a replacement. A `schema_loader` can contain an ordered list of loaders: properties are combined, earlier definitions win name conflicts, and each required field appears once.

`DynamicSchemaLoader` reads the first record returned by a `SimpleRetriever`, `AsyncRetriever`, or `CustomRetriever`. `SchemaTypeIdentifier` selects the property list, field names, and types; `types_mapping` converts source types to Airbyte field types, including `ComplexFieldType` array items. The loader builds nullable JSON Schema fields, then applies `schema_filter` and ordered `schema_transformations`.

`concurrency_level` sets the maximum number of active stream or partition reads across a declarative sync. Records and checkpoints from independent streams may interleave, while parent streams finish before their dependent streams begin. Add `stream_groups` to serialize reads for streams that share an API resource. `default_concurrency` accepts a positive integer or a Jinja expression; set `max_concurrency` to cap values derived from configuration.

`spec.config_normalization_rules` applies ordered `ConfigMigration` steps and configuration transformations before source operations. `ConfigAddFields`, `ConfigRemapField`, and `ConfigRemoveFields` update nested configuration values, while `CustomConfigTransformation` classes implement `transform(config)`. Configuration rules can validate values by path or predicate with JSON Schema, regular-expression, or custom validation strategies.

`state_migrations` supports `LegacyToPerPartitionStateMigration` and `CustomStateMigration` classes. Built-in implementations cover the upstream GitHub, GitLab, HubSpot, Intercom, Slack, Stripe, and Zendesk migrations. Connector-local classes and explicitly registered classes take precedence. Custom classes implement synchronous `shouldMigrate(streamState)` and `migrate(streamState)`. Migrations run in order for incremental stream state, and migrated state is checkpointed before records are read.

Set `RecordSelector.schema_normalization` to `Default` to cast values to the primitive types declared by the stream schema, including numeric and boolean strings. Values outside the target type keep their original representation, and scalar values can be wrapped when the schema declares an array of primitive items. Use `None` to keep values as received.

`CustomPaginationStrategy` loads a connector-local class with the same `class_name` and constructor pattern. Implement `nextPageToken(body, response, context, records)` to return a JSON object for the next request, or `undefined` when pagination is complete. The context includes the stream state, partition and slice, current token, page number, selected page record count, effective `pageSize`, optional `pageSizeOverride`, and last record. Optional `getInitialToken()` and `getPageSize()` methods set the first token and page size. The `page_token_option.field_name` selects the matching property from the token object; a JSON `field_path` places the full token object at a nested body path. A `RequestPath` strategy returns the next URL as `{ url: "https://api.example.com/page/2" }`.

```yaml
paginator:
  type: DefaultPaginator
  page_token_option:
    type: RequestOption
    inject_into: request_parameter
    field_name: page_token
  pagination_strategy:
    type: CustomPaginationStrategy
    class_name: source_example.pagination.CursorPage
    $parameters:
      page_size: 100
```

`CustomDecoder` loads a connector-local class with the same `class_name` and constructor pattern. Implement `decode(response)` to return an iterable or async iterable of decoded values. An optional `isStreamResponse()` method selects streaming mode when it returns `true`; otherwise the runtime buffers the decoded values before record selection.

```yaml
retriever:
  type: SimpleRetriever
  decoder:
    type: CustomDecoder
    class_name: source_example.decoders.ExportDecoder
    $parameters:
      record_separator: "\\n"
```

### API call budgets

Set a root-level `HTTPAPIBudget` to share request limits across streams. Policies are checked in order; the first matching policy applies. `FixedWindowCallRatePolicy` limits calls within an ISO 8601 period, `MovingWindowCallRatePolicy` enforces rolling intervals, and `UnlimitedCallRatePolicy` exempts matching requests. Matchers can use `method`, `url_base`, `url_path_pattern`, query `params`, request `headers`, and `weight`. The configured remaining and reset headers keep fixed-window counters aligned with the API response.

```yaml
api_budget:
  type: HTTPAPIBudget
  ratelimit_reset_header: x-ratelimit-reset
  ratelimit_remaining_header: x-ratelimit-remaining
  policies:
    - type: FixedWindowCallRatePolicy
      period: PT1H
      call_limit: 1000
      matchers:
        - method: GET
          url_base: https://api.example.com
          url_path_pattern: ^/v1/records
    - type: UnlimitedCallRatePolicy
      matchers:
        - url_path_pattern: ^/health
```

### Selective authentication

`SelectiveAuthenticator` reads a selection value from `authenticator_selection_path` and uses the matching entry from `authenticators`. It can choose any built-in authentication strategy, including `NoAuth`.

```yaml
authenticator:
  type: SelectiveAuthenticator
  authenticator_selection_path: [auth, type]
  authenticators:
    api_key:
      type: ApiKeyAuthenticator
      header: Authorization
      api_token: "{{ config['credentials']['api_key'] }}"
    oauth:
      type: OAuthAuthenticator
      token_refresh_endpoint: https://api.example.com/token
      client_id: "{{ config['credentials']['client_id'] }}"
      client_secret: "{{ config['credentials']['client_secret'] }}"
      refresh_token: "{{ config['credentials']['refresh_token'] }}"
```

With `config.auth.type` set to `api_key`, the API key entry is selected; set it to `oauth` to select the OAuth entry.

### Rate-limited multi-token authentication

`RateLimitedMultipleTokenAuthenticator` rotates credentials across named quota pools. Provide tokens as an array or as a delimited string, then describe the quota status endpoint and the response paths for each pool. Request matchers can route different endpoints into separate pools. When every token reaches its limit, the authenticator waits for the earliest reset, bounded by `max_wait_time`. Response headers can keep the local counters aligned with quotas shared by other clients.

```yaml
authenticator:
  type: RateLimitedMultipleTokenAuthenticator
  tokens:
    - "{{ config['token_1'] }}"
    - "{{ config['token_2'] }}"
  quota_status_source:
    type: QuotaStatusSource
    url: https://api.example.com/rate_limit
    http_method: GET
  quotas:
    - type: TokenQuota
      name: rest
      remaining_path: [resources, core, remaining]
      reset_path: [resources, core, reset]
      matchers:
        - method: GET
          url_base: https://api.example.com
          url_path_pattern: ^/v1/
      remaining_header: X-RateLimit-Remaining
      reset_header: X-RateLimit-Reset
      exhaustion_status_codes: [429]
```

`limit_path` provides the pool's full quota for proactive throttling. `remaining_header`, `reset_header`, and `limit_header` reconcile counters from ordinary responses; `exhaustion_status_codes` identifies responses that mark a token's pool as spent.

### Custom authentication

`CustomAuthenticator` loads an exported class from a connector-local JavaScript module. Its `class_name` uses the `source_<name>.module.Class` format; the module file is resolved under the directory containing the manifest. The class implements `DeclarativeCustomAuthenticator` and receives rendered `parameters`, connector `configuration`, the shared HTTP `client`, `streamName`, and `baseDirectory` in its constructor.

```yaml
authenticator:
  type: CustomAuthenticator
  class_name: source_example.components.TenantAuthenticator
  parameters:
    header_name: X-Tenant
```

Export `TenantAuthenticator` from `components.js` in the connector directory. Classes can implement `apply(headers, configuration)` and optionally provide request parameters or body fields through the `DeclarativeCustomAuthenticator` interface. In-memory manifests can pass `customAuthenticatorClasses` to `DeclarativeManifestSource` as a map keyed by the full `class_name`.

### JWT authentication

`JwtAuthenticator` signs a new token for each request and sends it through `Authorization` by default. It supports HS256/384/512, ES256/ES256K/384/512, RS256/384/512, PS256/384/512, and EdDSA. HMAC uses a configured secret string; RSA, EC, and EdDSA use PEM private keys, including encrypted PEM keys with `passphrase`. Claims can include issuer, subject, audience, additional payload values, and the generated `iat`, `exp`, and `nbf` timestamps. Key IDs and additional JWT headers are configurable, and `iat_backdate_seconds` supports clock differences.

```yaml
authenticator:
  type: JwtAuthenticator
  algorithm: HS256
  secret_key: "{{ config['jwt_secret'] }}"
  token_duration: 1200
  jwt_headers:
    kid: "{{ config['key_id'] }}"
  jwt_payload:
    iss: "{{ config['client_id'] }}"
  additional_jwt_payload:
    scope: "{{ config['jwt_scope'] }}"
```

Set `request_option` to inject the token into a request header, query parameter, form body, or JSON body. JSON body options accept `field_path` for nested fields. `base64_encode_secret_key` supports APIs that require a base64-encoded HMAC key.

### Session-token authentication

`SessionTokenAuthenticator` obtains a token from a configurable login requester and reads it from `session_token_path`. A JSON login response is used by default; set `decoder` to `XmlDecoder` for XML login responses, and the path resolves against the decoded XML object. Set `expiration_duration` to reuse the token for an ISO 8601 duration. The token can be sent with Bearer authentication or an API key request option; API key templates can format it with `{{ session_token }}`.

```yaml
authenticator:
  type: SessionTokenAuthenticator
  login_requester:
    type: HttpRequester
    url_base: https://api.example.com
    path: /session
    http_method: POST
    request_body_json:
      username: "{{ config['username'] }}"
      password: "{{ config['password'] }}"
  session_token_path: [access_token]
  expiration_duration: PT1H
  request_authentication:
    type: ApiKey
    inject_into:
      type: RequestOption
      inject_into: header
      field_name: Authorization
    api_token: "Token {{ session_token }}"
```

`LegacySessionTokenAuthenticator` validates a configured session token and can obtain a replacement by posting username and password to its login path.

### Parent-derived stream partitions

`SubstreamPartitionRouter` reads parent records and sends one child request for each non-null `parent_key`. Parent definitions can be shared with a root stream through `$ref`; selecting the child reads its parent as a dependency and emits only the streams selected in the catalog. `ParentStreamConfig.extra_fields` adds projected values under `stream_slice.extra_fields`. Set `incremental_dependency: true` when both streams use cursors and the child is selected for an incremental sync; parent cursor state is checkpointed with the child after its partition completes. When combining multiple substream routers, the runtime reads parent changes and snapshots to include combinations with previously seen parents. It checkpoints the parent cursors after all affected child combinations finish.

`IncrementingCountCursor` and `DatetimeBasedCursor` checkpoint each completed slice after its pages finish. An interrupted slice can then replay records with shared or out-of-order cursor values. Set `lookback_window` on a datetime cursor to include late-arriving records in subsequent syncs.

Datetime cursors support Unix-second formats such as `%s` and `%s_as_float` with ISO-formatted or relative boundaries. Unclamped cursors include the current partial slice through the configured end time.

Partitioned streams using a shared cursor read each partition from the saved cursor and checkpoint the latest value after all partitions finish.

```yaml
streams:
  - type: DeclarativeStream
    name: users
    schema_loader:
      type: InlineSchemaLoader
      schema: { type: object, properties: { id: { type: string }, email: { type: string } } }
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: https://api.example.com
        path: /v1/users
      record_selector:
        type: RecordSelector
        extractor: { type: DpathExtractor, field_path: [data] }
  - type: DeclarativeStream
    name: orders
    retriever:
      type: SimpleRetriever
      partition_router:
        type: SubstreamPartitionRouter
        parent_stream_configs:
          - type: ParentStreamConfig
            stream: { $ref: "#/streams/0" }
            parent_key: id
            partition_field: user_id
            request_option:
              type: RequestOption
              inject_into: request_parameter
              field_name: user_id
            extra_fields: [[email]]
      requester:
        type: HttpRequester
        url_base: https://api.example.com
        path: /v1/orders
        request_parameters:
          contact: "{{ stream_slice.extra_fields.email }}"
      record_selector:
        type: RecordSelector
        extractor: { type: DpathExtractor, field_path: [data] }
```

### Grouped partitions

`GroupingPartitionRouter` batches values from a nested router into one request slice. It deduplicates values within each batch by default, and the grouped values are available as arrays in `stream_partition`.

```yaml
streams:
  - type: DeclarativeStream
    name: users
    retriever:
      type: SimpleRetriever
      partition_router:
        type: GroupingPartitionRouter
        group_size: 100
        underlying_partition_router:
          type: ListPartitionRouter
          cursor_field: id
          values: "{{ config['user_ids'] }}"
      requester:
        type: HttpRequester
        url_base: https://api.example.com
        path: /v1/users/batch
        request_parameters:
          ids: "{{ stream_partition['id'] }}"
```

The `ids` query parameter is repeated once for each value in the batch. Grouped arrays can also be interpolated into `request_body_json`.

### Combined response extraction

`CombinedExtractor` reads records from multiple paths in one response. `mode: union` emits records from each extractor in order; `mode: first_match` uses the first extractor that returns records. `skip_empty_records: true` drops empty records while preserving their contribution to page-size pagination.

```yaml
record_selector:
  type: RecordSelector
  extractor:
    type: CombinedExtractor
    mode: union
    extractors:
      - type: DpathExtractor
        field_path: [data, issues]
      - type: DpathExtractor
        field_path: [data, pull_requests]
```

### FileUploader attachments

Add `file_uploader` to a `DeclarativeStream` to download one attachment for each selected record. The source stages each file under the sync directory and emits its `file_reference` with the record. `filename_extractor` can build relative paths from record fields; the default uses a generated unique name. Set `max_file_size_bytes`, `allowed_extensions`, and `allowed_content_types` to define file limits and formats. Set `include_files: false` on a configured stream for record-only syncs.

```yaml
type: DeclarativeStream
name: documents
retriever:
  type: SimpleRetriever
  requester:
    type: HttpRequester
    url: https://api.example.com/v1/documents
  record_selector:
    type: RecordSelector
    extractor:
      type: DpathExtractor
      field_path: [data]
file_uploader:
  type: FileUploader
  requester:
    type: HttpRequester
    url: "{{ download_target }}"
  download_target_extractor:
    type: DpathExtractor
    field_path: [attachment_url]
  filename_extractor: "{{ record.id }}/{{ record.file_name }}"
  max_file_size_bytes: 10000000
  allowed_extensions: [pdf]
```

### File-backed schemas

`JsonFileSchemaLoader` reads stream schemas from JSON files in the connector directory. Set `file_path` relative to the manifest file; `loadDeclarativeSource` uses the manifest directory, and in-memory manifests can provide a `baseDirectory`.

## Resource cleanup

Use `await using` with `SyncJobRunner` and `PostgresControlPlaneStore` to call `close()`
on scope exit. Use `using` with `SqliteControlPlaneStore` to call `close()` on scope
exit.

Declare the store first and the job runner second so the runner finishes releasing its
jobs before the database closes.

## Narrow caught errors

Import `isControlPlaneError` from `airbyte-typescript` or
`airbyte-typescript/errors`. `isControlPlaneError(error, 404)` narrows
`error.statusCode` to `404`. Pass `error` alone to match the class. Pass several values to match any one of them.

## Development

```sh
npm run typecheck
npm run build
npm test
```

Run `npm run test:coverage` to build the package and collect coverage in
`coverage/`. The HTML report shows covered lines and branches. Use
`npm run coverage:gaps -- 30` to find the files with the most uncovered lines.
The local `npm run coverage:check` command checks the 99% target for lines,
statements, functions, and branches. Configure the disposable services below to
include their integration tests in the report.

Builds clear and regenerate `dist`. Packaging runs a fresh build before creating the archive and includes TypeScript sources for editor and debugger navigation.

The local test suite builds the package and exercises protocol validation, sync
progress, checkpoint acknowledgements, and incremental file resumption.

To run the suite with disposable local PostgreSQL and MySQL servers, use
`npm run test:local-databases`. The runner requires Python 3, PostgreSQL tools,
OpenSSL, and MySQL 8 tools. It binds servers to loopback and removes their data
after shutdown. Run it as an unprivileged user. Set `AIRBYTE_LOCAL_PG_BIN` to
the PostgreSQL binary directory if automatic discovery selects another version.
Use `python3 scripts/test-local-databases.py --only mysql` or `--only postgres`
to start one server. A command after `--` replaces the default `npm test`.
The runner clears other `AIRBYTE_TEST_*` settings to keep tests on these servers.
When MySQL runs under a confined profile, set `TMPDIR` to a directory it can access, such as `/var/tmp` on Ubuntu.
If shutdown fails, it keeps the temporary files and reports their location.

Add `--with-clickhouse` to start ClickHouse alongside the relational servers, or
use `--only clickhouse` to start it alone. The runner looks for `clickhouse`
on PATH. Set `AIRBYTE_LOCAL_CLICKHOUSE_BIN` to use another binary.

Add `--with-mongodb` to start a single-node MongoDB replica set for change-stream
tests. The runner finds `mongod` on PATH or uses `AIRBYTE_LOCAL_MONGOD_BIN`.
Add `--with-dynamodb` to start DynamoDB Local. Set `AIRBYTE_LOCAL_DYNAMODB_DIR`
to the extracted directory containing `DynamoDBLocal.jar` and `DynamoDBLocal_lib`.
DynamoDB Local requires a JDK 17 or newer. Both services bind to loopback and
use disposable data. Use `--only mongodb` or `--only dynamodb` to run either alone.

Add `--with-kafka` to start a single-node Kafka broker with plaintext and SASL
PLAIN listeners. Set `AIRBYTE_LOCAL_KAFKA_DIR` to the Kafka 4.1 distribution
directory, or use `--only kafka` to run it alone. The SASL listener uses the
test credentials configured in the Kafka integration tests.

Add `--with-azure`, `--with-s3`, or `--with-gcs` to run the object storage
tests against Azurite, S3RVER, and fake-gcs-server. The runner finds
`azurite-blob`, `s3rver`, and `fake-gcs-server` on PATH. Set
`AIRBYTE_LOCAL_AZURITE_BIN`, `AIRBYTE_LOCAL_S3RVER_BIN`, or
`AIRBYTE_LOCAL_GCS_BIN` to select another executable. Each service also supports
`--only azure`, `--only s3`, or `--only gcs`.

Set `AIRBYTE_TEST_POSTGRES_URL` and `AIRBYTE_TEST_MYSQL_URL` to disposable database servers to run the relational integration tests. The test accounts need permission to create and remove temporary schemas or databases.

Set `AIRBYTE_TEST_POSTGRES_CDC_URL` to a disposable PostgreSQL server with logical replication enabled to run the CDC integration test. The test account creates a publication and replication slot.

Set `AIRBYTE_TEST_MYSQL_CDC_URL` to a disposable MySQL server with the CDC settings above to run the binlog integration test. The test account also creates databases and rotates binary logs.

Additional integration tests run when their disposable services are configured.

| Environment variable | Service |
| --- | --- |
| `AIRBYTE_TEST_MONGODB_URL` | MongoDB replica set with change streams |
| `AIRBYTE_TEST_KAFKA_BROKERS` | Kafka plaintext bootstrap servers |
| `AIRBYTE_TEST_KAFKA_SASL_BROKERS` | Kafka SASL/PLAIN servers configured with the test credentials |
| `AIRBYTE_TEST_DYNAMODB_ENDPOINT` | DynamoDB Local endpoint |
| `AIRBYTE_TEST_ELASTICSEARCH_ENDPOINT` | Disposable Elasticsearch endpoint with anonymous access |
| `AIRBYTE_TEST_AZURE_BLOB_ENDPOINT` | Azure Blob endpoint using the Azurite development account |
| `AIRBYTE_TEST_S3_ENDPOINT` | S3-compatible endpoint using the S3RVER test credentials |
| `AIRBYTE_TEST_GCS_ENDPOINT` | GCS emulator endpoint |
| `AIRBYTE_TEST_MSSQL_URL` | SQL Server connection URL |
| `AIRBYTE_TEST_ORACLE_URL` | Oracle connection URL |

Run `npm test` with the desired variables set. The GCS integration checks
conditional resumable uploads with fake-gcs-server 1.56.1.

The Airbyte protocol JSON Schema version and source license are recorded in `spec/` and `NOTICE`.

### Resume an appended file

Keep the checkpoint with the input it describes. The JSONL and CSV cases
append rows, resume from the saved offset, then check how the reader handles
a rewritten or truncated file.

```sh
npm run build
node --test test/files/file-checkpoint.test.mjs
```
