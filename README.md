# Airbyte TypeScript - Build connectors and run incremental data syncs

Move data between files, databases and APIs with the Airbyte CLI for Node.js. You can also define an HTTP source in YAML or write your own connector in TypeScript.

Node.js 22.15+ · [`airbyte-typescript` on npm](https://www.npmjs.com/package/airbyte-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Copy two JSON Lines records into `output.jsonl`, then repeat the sync to check how a full refresh handles existing rows. Start in a fresh directory.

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

You’ll see `Ada` and `Sam` in the `data` fields. Run the same sync again and you’ll still have two records. A full refresh replaces the selected stream by default.

## Choose connectors

The base package includes JSONL, CSV, SQLite and the sync runtime. To copy PostgreSQL data into Iceberg tables on S3, ask the CLI which drivers you need.

```sh
npx airbyte drivers source postgres
npx airbyte drivers destination s3-data-lake
```

Run the printed install commands in your project. Import each connector from its own entry point, such as `airbyte-typescript/connectors/postgres`. The [driver guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#install-connector-drivers) covers the package root, the control plane and migration from the all-in-one entry point.

## Resume local file syncs

To pick up new lines as a file grows, [use incremental append mode](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#resume-local-file-syncs) and keep the state file with its input. The sync saves checkpoints as the destination confirms delivery. The next run starts from that checkpoint.

## Capabilities

- [Sync CSV files](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#sync-csv-files) or [capture PostgreSQL changes](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#sync-postgresql-databases).
- [Build an HTTP source](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#build-an-http-source) and configure authentication and pagination.
- [Run the control plane](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#run-the-control-plane) to manage jobs and connections.

## Command line

Run `npx airbyte --help` to see available options. Run `npx airbyte --version` to check the installed version.

Run `npx airbyte drivers all` to print the install command for all optional connector drivers. The [order sync](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/order-changes.md) shows how to restart a file transfer at a saved boundary.

[Connector guide](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md) · [Development](https://github.com/Lakehouse-Typescript/airbyte-typescript/blob/main/GUIDE.md#development)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `airbyte`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `airbyte` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/airbyte" --version
```
