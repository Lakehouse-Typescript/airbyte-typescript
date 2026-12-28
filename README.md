# Airbyte TypeScript — Data connectors and incremental syncs

Build Airbyte connectors in TypeScript and sync files, databases and APIs from Node.js. Use the CLI for local transfers or define an HTTP source in YAML. Each sync saves checkpoints as the destination confirms delivery.

Node.js 22.15+ · [`airbyte-typescript` on npm](https://www.npmjs.com/package/airbyte-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Start in a fresh directory. These commands create two JSON Lines records, configure a source and destination, and run a full refresh.

```sh
npm install airbyte-typescript
printf '%s\n' '{"id":1,"name":"Ada"}' '{"id":2,"name":"Sam"}' > input.jsonl
echo '{"path":"input.jsonl","stream_name":"records"}' > source.json
echo '{"path":"output.jsonl"}' > destination.json

npx airbyte sync \
  --source jsonl-file --source-config source.json \
  --destination jsonl-file --destination-config destination.json \
  --state .airbyte-state.json
cat output.jsonl
```

Look for `Ada` and `Sam` in the `data` fields. Run the sync again and you’ll still see two records. The default overwrite mode replaces the selected stream on each refresh.

## Choose connectors

The base install includes JSONL, CSV, SQLite and the sync runtime. To connect PostgreSQL to an Iceberg destination, run these commands and copy each printed install command into your project.

```sh
npx airbyte drivers source postgres
npx airbyte drivers destination s3-data-lake
```

Import classes from their connector entry points, such as `airbyte-typescript/connectors/postgres`. The [driver guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#install-connector-drivers) covers the package root, the control plane and migration from the all-in-one entry point.

## Resume local file syncs

For an append workflow, [use incremental append mode](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#resume-local-file-syncs) and keep the state file with its input. Add new lines to the input, then rerun the sync to pick up where you left off.

## Capabilities

- [Sync CSV files](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#sync-csv-files) or [capture PostgreSQL changes](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#sync-postgresql-databases).
- [Build an HTTP source](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#build-an-http-source) and configure authentication and pagination.
- [Run the control plane](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#run-the-control-plane) to manage jobs and connections.

[Connector guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md) · [Development](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#development)
