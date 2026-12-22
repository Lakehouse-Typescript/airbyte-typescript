import type { Pool } from 'pg';
import { scopedAdvisoryKey } from './postgres-locks.js';
import { observePostgresPool, withPostgresTransaction } from './postgres-client.js';

const migrationLockKey = 'airbyte_typescript_control_plane_schema';

const initialSchema = [
  `CREATE TABLE applications (
    application_id TEXT PRIMARY KEY,
    slot INTEGER NOT NULL DEFAULT 1 UNIQUE CHECK (slot = 1),
    name TEXT NOT NULL,
    client_id TEXT NOT NULL UNIQUE,
    credentials_json TEXT NOT NULL,
    created_at BIGINT NOT NULL
  )`,
  `CREATE TABLE workspaces (
    workspace_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    notifications_json TEXT,
    created_at TEXT NOT NULL,
    deleted_at TEXT
  )`,
  `CREATE TABLE tags (
    tag_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    name TEXT NOT NULL,
    color TEXT NOT NULL,
    UNIQUE (workspace_id, name)
  )`,
  'CREATE INDEX tags_workspace_idx ON tags(workspace_id, name, tag_id)',
  'CREATE UNIQUE INDEX tags_id_workspace_uidx ON tags(tag_id, workspace_id)',
  `CREATE TABLE workspace_oauth_credentials (
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    actor_type TEXT NOT NULL,
    name TEXT NOT NULL,
    configuration_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace_id, actor_type, name)
  )`,
  `CREATE TABLE oauth_requests (
    state_hash TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    context_json TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL
  )`,
  `CREATE TABLE connector_definitions (
    definition_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    role TEXT NOT NULL,
    name TEXT NOT NULL,
    docker_repository TEXT NOT NULL,
    docker_image_tag TEXT NOT NULL,
    documentation_url TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (workspace_id, role, name)
  )`,
  'CREATE INDEX connector_definitions_workspace_idx ON connector_definitions(workspace_id, role, created_at, definition_id)',
  `CREATE TABLE declarative_source_definitions (
    definition_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    name TEXT NOT NULL,
    manifest_json TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (workspace_id, name)
  )`,
  'CREATE INDEX declarative_source_definitions_workspace_idx ON declarative_source_definitions(workspace_id, created_at, definition_id)',
  `CREATE TABLE sources (
    source_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    source_type TEXT NOT NULL,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    configuration_json TEXT NOT NULL,
    connector_json TEXT NOT NULL,
    connector_definition_id TEXT REFERENCES connector_definitions(definition_id),
    declarative_source_definition_id TEXT REFERENCES declarative_source_definitions(definition_id),
    created_at TEXT NOT NULL,
    deleted_at TEXT
  )`,
  'CREATE INDEX sources_workspace_idx ON sources(workspace_id, created_at)',
  `CREATE TABLE destinations (
    destination_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    destination_type TEXT NOT NULL,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    configuration_json TEXT NOT NULL,
    connector_json TEXT NOT NULL,
    connector_definition_id TEXT REFERENCES connector_definitions(definition_id),
    created_at TEXT NOT NULL,
    deleted_at TEXT
  )`,
  'CREATE INDEX destinations_workspace_idx ON destinations(workspace_id, created_at)',
  `CREATE TABLE airbyte_secrets (
    secret_coordinate TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    secret_json TEXT NOT NULL,
    created_at TEXT NOT NULL
  )`,
  `CREATE TABLE connections (
    connection_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    source_id TEXT NOT NULL REFERENCES sources(source_id),
    destination_id TEXT NOT NULL REFERENCES destinations(destination_id),
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
    schedule_type TEXT NOT NULL,
    schedule_json TEXT NOT NULL,
    next_run_at TEXT,
    status TEXT NOT NULL,
    schema_change_policy TEXT NOT NULL DEFAULT 'propagate_all',
    namespace_definition TEXT NOT NULL DEFAULT 'destination',
    namespace_format TEXT,
    prefix TEXT NOT NULL DEFAULT '',
    catalog_json TEXT,
    configurations_json TEXT,
    source_catalog_json TEXT,
    pending_source_catalog_json TEXT,
    sync_id INTEGER NOT NULL DEFAULT 0,
    stream_generations_json TEXT NOT NULL DEFAULT '{}',
    deleted_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
  )`,
  'CREATE INDEX connections_workspace_idx ON connections(workspace_id, created_at)',
  'CREATE UNIQUE INDEX connections_id_workspace_uidx ON connections(connection_id, workspace_id)',
  `CREATE TABLE connection_tags (
    connection_id TEXT NOT NULL,
    tag_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    PRIMARY KEY (connection_id, tag_id),
    FOREIGN KEY (connection_id, workspace_id)
      REFERENCES connections(connection_id, workspace_id) ON DELETE CASCADE,
    FOREIGN KEY (tag_id, workspace_id)
      REFERENCES tags(tag_id, workspace_id) ON DELETE CASCADE
  )`,
  'CREATE INDEX connection_tags_workspace_tag_idx ON connection_tags(workspace_id, tag_id, connection_id)',
  `CREATE TABLE jobs (
    job_id TEXT PRIMARY KEY,
    connection_id TEXT NOT NULL REFERENCES connections(connection_id),
    job_type TEXT NOT NULL,
    status TEXT NOT NULL,
    triggered_by TEXT NOT NULL DEFAULT 'manual',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    started_at TEXT,
    next_attempt_at TEXT,
    ended_at TEXT,
    result_json TEXT,
    error_message TEXT,
    catalog_json TEXT,
    stream_descriptors_json TEXT,
    refresh_mode TEXT,
    state_reset_complete INTEGER NOT NULL DEFAULT 0,
    complete_failures INTEGER NOT NULL DEFAULT 0,
    partial_failures INTEGER NOT NULL DEFAULT 0,
    successive_complete_failures INTEGER NOT NULL DEFAULT 0
  )`,
  'CREATE INDEX jobs_queue_idx ON jobs(status, created_at)',
  'CREATE INDEX jobs_connection_idx ON jobs(connection_id, created_at)',
  'CREATE INDEX jobs_retry_idx ON jobs(status, next_attempt_at, created_at)',
  `CREATE TABLE job_events (
    sequence BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
    created_at TEXT NOT NULL,
    message_json TEXT NOT NULL,
    attempt_number INTEGER
  )`,
  'CREATE INDEX job_events_job_idx ON job_events(job_id, sequence)',
  `CREATE TABLE job_attempts (
    job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    ended_at TEXT,
    records_read INTEGER NOT NULL DEFAULT 0,
    records_passed_to_destination INTEGER NOT NULL DEFAULT 0,
    records_committed INTEGER NOT NULL DEFAULT 0,
    records_rejected INTEGER NOT NULL DEFAULT 0,
    checkpoints_committed INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    failure_type TEXT,
    PRIMARY KEY (job_id, attempt_number)
  )`,
  'CREATE INDEX job_attempts_job_idx ON job_attempts(job_id, attempt_number)',
  `CREATE TABLE webhook_deliveries (
    delivery_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    status TEXT NOT NULL,
    delivery_json TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    delivered_at TEXT,
    last_error TEXT
  )`,
  'CREATE INDEX webhook_deliveries_queue_idx ON webhook_deliveries(status, next_attempt_at, created_at)',
  `CREATE TABLE worker_ownership (
    owner_key TEXT PRIMARY KEY CHECK (owner_key = 'sync_runner'),
    owner_id TEXT NOT NULL,
    process_id INTEGER NOT NULL,
    host_name TEXT NOT NULL,
    started_at TEXT NOT NULL
  )`,
] as const;

export async function migratePostgresControlPlane(pool: Pool): Promise<void> {
  const stopObservingPool = observePostgresPool(pool);
  try {
    await applyPostgresMigrations(pool);
  } finally {
    stopObservingPool();
  }
}

async function applyPostgresMigrations(pool: Pool): Promise<void> {
  await withPostgresTransaction(pool, async (client) => {
    await client.query(`SELECT pg_advisory_xact_lock(${scopedAdvisoryKey})`, [migrationLockKey]);
    await client.query('CREATE TABLE IF NOT EXISTS airbyte_typescript_schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)');
    const applied = await client.query<{ version: number | string }>(
      'SELECT version FROM airbyte_typescript_schema_migrations',
    );
    const versions = new Set(applied.rows.map((row) => Number(row.version)));
    if (!versions.has(1)) {
      for (const statement of initialSchema) await client.query(statement);
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [1, 'initial_control_plane_schema', new Date().toISOString()],
      );
      versions.add(1);
    }
    if (!versions.has(2)) {
      await client.query('ALTER TABLE jobs ADD COLUMN cancel_requested_at TEXT');
      await client.query('ALTER TABLE worker_ownership DROP CONSTRAINT worker_ownership_pkey');
      await client.query('ALTER TABLE worker_ownership ADD PRIMARY KEY (owner_key, owner_id)');
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [2, 'concurrent_worker_coordination', new Date().toISOString()],
      );
    }
    if (!versions.has(3)) {
      await client.query(`CREATE TABLE connection_states (
        connection_id TEXT PRIMARY KEY REFERENCES connections(connection_id) ON DELETE CASCADE,
        state_json TEXT NOT NULL
      )`);
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [3, 'shared_connection_checkpoints', new Date().toISOString()],
      );
    }
    if (!versions.has(4)) {
      await client.query('ALTER TABLE job_attempts ADD COLUMN record_counts_scope TEXT');
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [4, 'checkpointed_record_counts', new Date().toISOString()],
      );
    }
    if (!versions.has(5)) {
      await client.query('ALTER TABLE connections ADD COLUMN schedule_exhausted INTEGER NOT NULL DEFAULT 0');
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [5, 'completed_cron_schedules', new Date().toISOString()],
      );
    }
    if (!versions.has(6)) {
      await client.query('ALTER TABLE connections ADD COLUMN mapping_refresh_required INTEGER NOT NULL DEFAULT 0');
      await client.query(
        'INSERT INTO airbyte_typescript_schema_migrations (version, name, applied_at) VALUES ($1, $2, $3)',
        [6, 'mapping_refresh_requirements', new Date().toISOString()],
      );
    }
  });
}
