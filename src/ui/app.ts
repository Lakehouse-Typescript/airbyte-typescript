import { JsonNumberPrecisionError, parseDecimalWithNumberFidelity, parseJsonWithNumberFidelity } from '../core/json.js';

type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };
type JsonObject = { [key: string]: JsonValue };
type Page<T> = { data: T[]; next?: string; previous?: string };
type Workspace = { workspaceId: string; name: string; notifications?: JsonObject };
type WorkspaceTag = { tagId: string; name: string; color: string; workspaceId: string };
type ApiApplication = { id: string; name: string; clientId: string; clientSecret: string; createdAt: number };
type ConnectorEntry = {
  definitionId: string;
  role: 'source' | 'destination';
  connectorName: string;
  connectorType: string;
  name: string;
  dockerRepository: string;
  dockerImageTag: string;
  supportLevel?: string;
  releaseStage?: string;
  specification?: ConnectorSpecification;
};
type DeclarativeSourceDefinition = {
  id: string;
  workspaceId: string;
  name: string;
  manifest: JsonObject;
  version: number;
  createdAt: string;
  updatedAt: string;
};
type DeclarativeBuilderAuth = 'none' | 'bearer' | 'api_key' | 'basic';
type DeclarativeBuilderPagination = 'none' | 'PageIncrement' | 'OffsetIncrement' | 'CursorPagination';
type DeclarativeBuilderInjection = 'request_parameter' | 'header' | 'body_data' | 'body_json' | 'request_path';
type DeclarativeBuilderRequestBody = 'none' | 'json' | 'form';
type DeclarativeBuilderPaginationOptionState = {
  injection: DeclarativeBuilderInjection;
  fieldName: string;
  fieldPath: string;
};
type DeclarativeBuilderStream = {
  name: string;
  path: string;
  httpMethod: string;
  recordPath: string;
  schemaJson: string;
  requestParametersJson: string;
  requestHeadersJson: string;
  requestBody: DeclarativeBuilderRequestBody;
  requestBodyJson: string;
  pagination: DeclarativeBuilderPagination;
  pageSize: string;
  pageSizeInjection: DeclarativeBuilderInjection | 'none';
  pageSizeFieldName: string;
  pageSizeFieldPath: string;
  pageTokenInjection: DeclarativeBuilderInjection;
  pageTokenFieldName: string;
  pageTokenFieldPath: string;
  startFromPage: string;
  injectOnFirstRequest: boolean;
  cursorValue: string;
  stopCondition: string;
};
type DeclarativeBuilderState = {
  baseUrl: string;
  version: string;
  auth: DeclarativeBuilderAuth;
  credentialField: string;
  requestField: string;
  usernameField: string;
  passwordField: string;
  streams: DeclarativeBuilderStream[];
};
type ConnectorSpecification = { connectionSpecification: JsonSchema; [key: string]: unknown };
type ActorOAuthDetails = { userInputSchema?: JsonSchema; serverInputSchema?: JsonSchema };
type OAuthFormControl = HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement | HTMLButtonElement;
type PendingOAuthFlow = {
  role: 'source' | 'destination';
  mode: 'create' | 'edit';
  workspaceId: string;
  actorId?: string;
  popup: Window;
  channel: BroadcastChannel;
  form: HTMLFormElement;
  requestBody: Record<string, unknown>;
  disabledControls: Array<{ element: OAuthFormControl; wasDisabled: boolean }>;
  closeWatcher?: number;
};
type JsonSchema = {
  type?: string | string[];
  title?: string;
  description?: string;
  properties?: Record<string, JsonSchema>;
  required?: string[];
  items?: JsonSchema;
  enum?: JsonValue[];
  default?: JsonValue;
  format?: string;
  airbyte_secret?: boolean;
  [key: string]: unknown;
};
type ActorResource = {
  sourceId?: string;
  destinationId?: string;
  name: string;
  sourceType?: string;
  destinationType?: string;
  workspaceId: string;
  configuration: JsonObject;
  createdAt: string;
};
type Connection = {
  connectionId: string;
  name: string;
  sourceId: string;
  destinationId: string;
  workspaceId: string;
  tags: WorkspaceTag[];
  status: 'active' | 'inactive' | 'deprecated';
  namespaceDefinition: 'source' | 'destination' | 'custom_format';
  namespaceFormat?: string;
  prefix: string;
  schemaChangePolicy?: 'propagate_all' | 'propagate_fields' | 'approve_changes' | 'stop_on_change';
  schemaChangesPending?: boolean;
  schemaChangeSummary?: {
    addedStreams: string[];
    removedStreams: string[];
    addedFields: string[];
    removedFields: string[];
    modifiedFields: string[];
    breakingChanges: string[];
  };
  schedule: { scheduleType: string; basicTiming?: string; cronExpression?: string; timeZone?: string; cronDialect?: 'quartz' | 'unix' };
  configurations?: { streams: JsonObject[]; [key: string]: JsonValue };
  catalog?: { streams: JsonObject[]; [key: string]: JsonValue };
  nextRunAt?: string;
};
type Job = {
  jobId: string;
  connectionId: string;
  jobType: 'sync' | 'reset' | 'clear' | 'refresh';
  status: string;
  createdAt: string;
  startedAt?: string;
  cancelRequestedAt?: string;
  updatedAt?: string;
  nextAttemptAt?: string;
  endedAt?: string;
  errorMessage?: string;
  streamDescriptors?: Array<{ name: string; namespace?: string | null }>;
  refreshMode?: 'remove_records' | 'retain_records';
  attempts?: JobAttempt[];
  result?: {
    recordCountsScope?: 'checkpointed';
    recordsRead?: number;
    recordsCommitted?: number;
    recordsRejected?: number;
    checkpointsCommitted?: number;
  };
};
type JobAttempt = {
  jobId: string;
  attemptNumber: number;
  status: string;
  startedAt: string;
  endedAt?: string;
  recordCountsScope?: 'checkpointed';
  recordsRead: number;
  recordsPassedToDestination: number;
  recordsCommitted: number;
  recordsRejected: number;
  checkpointsCommitted: number;
  errorMessage?: string;
  failureType?: string;
};
type JobEvent = {
  jobId: string;
  sequence: number;
  createdAt: string;
  message: JsonObject;
  attemptNumber?: number;
};
type JobEventPage = Page<JobEvent> & { total: number; limit: number; offset: number };
type StreamProperty = {
  streamName: string;
  streamNamespace?: string;
  jsonSchema: JsonObject;
  syncModes: string[];
  supportedSyncModes: string[];
  sourceDefinedCursorField: boolean;
  defaultCursorField: string[];
  sourceDefinedPrimaryKey: string[][];
};
type StreamPropertiesResponse = { streams: StreamProperty[] };
type View = 'overview' | 'sources' | 'destinations' | 'connections' | 'jobs' | 'tags' | 'settings' | 'catalog';

class ApiError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
    this.name = 'ApiError';
  }
}

const apiBase = '/api/public/v1';
function requiredElement<T extends Element>(selector: string): T {
  const element = document.querySelector<T>(selector);
  if (!element) throw new Error(`The administration page is missing ${selector}`);
  return element;
}

const main = requiredElement<HTMLElement>('#main-content');
const modal = requiredElement<HTMLDialogElement>('#modal');
const workspaceSelect = requiredElement<HTMLSelectElement>('#workspace-select');
const deleteWorkspaceButton = requiredElement<HTMLButtonElement>('#delete-workspace-button');
const logoutButton = requiredElement<HTMLButtonElement>('#logout-button');
const apiIndicator = requiredElement<HTMLElement>('#api-indicator');
const toastRegion = requiredElement<HTMLElement>('#toast-region');

let accessToken: string | undefined;
let accessTokenExpiresAt = 0;
let applicationSession = 0;
let workspaceRequest = 0;
let applicationCredentials: { clientId: string; clientSecret: string } | undefined;
let applicationTokenRefresh: Promise<void> | undefined;
let jobRefreshTimer: number | undefined;
let discovery: StreamProperty[] | undefined;
let connectorDetails = new Map<string, ConnectorEntry>();
const actorFormSpecs = new WeakMap<HTMLFormElement, ConnectorSpecification>();
const actorFormConfigurations = new WeakMap<HTMLFormElement, JsonObject>();
let pendingOAuthFlow: PendingOAuthFlow | undefined;

const state: {
  page: View;
  workspaces: Workspace[];
  workspaceId: string;
  sources: ActorResource[];
  destinations: ActorResource[];
  connections: Connection[];
  connectionTagFilter: string;
  jobs: Job[];
  tags: WorkspaceTag[];
  catalog: ConnectorEntry[];
  catalogRole: 'source' | 'destination';
  catalogSearch: string;
  loading: boolean;
  catalogLoading: boolean;
} = {
  page: 'overview',
  workspaces: [],
  workspaceId: '',
  sources: [],
  destinations: [],
  connections: [],
  connectionTagFilter: '',
  jobs: [],
  tags: [],
  catalog: [],
  catalogRole: 'source',
  catalogSearch: '',
  loading: true,
  catalogLoading: false,
};

async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  await refreshAccessTokenIfNeeded();
  const headers = new Headers(init.headers);
  if (init.body !== undefined && !headers.has('content-type')) {
    headers.set('content-type', 'application/json');
  }
  if (accessToken) headers.set('authorization', `Bearer ${accessToken}`);
  const url = path.startsWith('/api/') ? path : apiBase + path;
  const response = await fetch(url, { ...init, headers });
  const text = await response.text();
  let body: unknown;
  try {
    body = text.length === 0 ? undefined : parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (response.ok && error instanceof JsonNumberPrecisionError) {
      throw new Error('The response contains a JSON number that would lose precision.', { cause: error });
    }
    body = text;
  }
  if (!response.ok) {
    const message = isObject(body) && typeof body.message === 'string'
      ? body.message
      : typeof body === 'string' && body.length > 0 ? body : `Request returned HTTP ${response.status}`;
    throw new ApiError(response.status, message);
  }
  return body as T;
}

async function allPages<T>(path: string): Promise<T[]> {
  const entries: T[] = [];
  let next: string | undefined = path;
  while (next) {
    const page: Page<T> = await api<Page<T>>(next);
    entries.push(...page.data);
    next = page.next;
  }
  return entries;
}

async function loadApplication(): Promise<void> {
  const session = applicationSession;
  setApiStatus('Connecting', '');
  let workspaces: Workspace[];
  try {
    workspaces = await allPages<Workspace>(`${apiBase}/workspaces?limit=100`);
  } catch (error) {
    if (session !== applicationSession) return;
    if (!isUnauthorized(error)) throw error;
    clearApplicationSession();
    const signedOutSession = applicationSession;
    try {
      const { data: applications } = await api<{ data: ApiApplication[] }>('/applications');
      if (signedOutSession !== applicationSession) return;
      if (applications.length === 0) {
        renderApplicationBootstrap();
        return;
      }
    } catch {
      if (signedOutSession !== applicationSession) return;
      // The application list requires an authenticated session once an application exists.
    }
    renderLogin('Enter the API application credentials to continue.');
    return;
  }
  if (session !== applicationSession) return;
  state.workspaces = workspaces;
  if (!state.workspaces.some((workspace) => workspace.workspaceId === state.workspaceId)) {
    state.workspaceId = state.workspaces[0]?.workspaceId ?? '';
  }
  renderWorkspaceSelect();
  if (state.workspaceId) {
    await loadWorkspaceData();
    return;
  }
  state.loading = false;
  if (session !== applicationSession) return;
  setApiStatus('Connected', 'connected');
  logoutButton.classList.toggle('hidden', accessToken === undefined);
  renderPage();
  updateJobRefreshTimer();
}

async function connectApplication(): Promise<void> {
  try {
    await loadApplication();
  } catch (error) {
    if (isUnauthorized(error)) {
      renderLogin();
      return;
    }
    setApiStatus('Connection issue', 'error');
    renderErrorPage(errorMessage(error));
  }
}

async function loadWorkspaceData(): Promise<boolean> {
  const request = ++workspaceRequest;
  if (!state.workspaceId) return true;
  const session = applicationSession;
  const workspaceId = state.workspaceId;
  const stale = () => request !== workspaceRequest || session !== applicationSession || workspaceId !== state.workspaceId;
  state.loading = true;
  renderWorkspaceSelect();
  renderPage();
  const query = `?workspaceIds=${encodeURIComponent(state.workspaceId)}&limit=100`;
  try {
    const [sources, destinations, connections, allJobs, tagResponse] = await Promise.all([
      allPages<ActorResource>(`${apiBase}/sources${query}`),
      allPages<ActorResource>(`${apiBase}/destinations${query}`),
      allPages<Connection>(`${apiBase}/connections${query}`),
      allPages<Job>(`${apiBase}/jobs?limit=100`),
      api<{ data: WorkspaceTag[] }>(`${apiBase}/tags?workspaceIds=${encodeURIComponent(state.workspaceId)}`),
    ]);
    if (stale()) return false;
    state.sources = sources;
    state.destinations = destinations;
    state.connections = connections;
    state.tags = tagResponse.data;
    if (!state.tags.some((tag) => tag.tagId === state.connectionTagFilter)) state.connectionTagFilter = '';
    const connectionIds = new Set(connections.map((connection) => connection.connectionId));
    state.jobs = allJobs.filter((job) => connectionIds.has(job.connectionId));
    state.loading = false;
    setApiStatus('Connected', 'connected');
    logoutButton.classList.toggle('hidden', accessToken === undefined);
    renderWorkspaceSelect();
    renderPage();
    updateJobRefreshTimer();
  } catch (error) {
    if (stale()) return false;
    state.loading = false;
    renderWorkspaceSelect();
    if (isUnauthorized(error)) {
      clearApplicationSession();
      renderLogin('Enter the API application credentials to continue.');
      return false;
    }
    setApiStatus('Connection issue', 'error');
    renderErrorPage(errorMessage(error));
    return false;
  }
  return true;
}

function renderWorkspaceSelect(): void {
  workspaceSelect.innerHTML = state.workspaces.map((workspace) => (
    `<option value="${escapeHtml(workspace.workspaceId)}"${workspace.workspaceId === state.workspaceId ? ' selected' : ''}>${escapeHtml(workspace.name)}</option>`
  )).join('');
  workspaceSelect.disabled = state.workspaces.length < 2;
  deleteWorkspaceButton.classList.toggle('hidden', state.workspaces.length < 2);
  deleteWorkspaceButton.disabled = state.loading;
}

function setApiStatus(label: string, status: '' | 'connected' | 'error'): void {
  apiIndicator.className = `api-indicator ${status}`.trim();
  apiIndicator.innerHTML = `<span class="indicator-dot"></span>${escapeHtml(label)}`;
}

function renderPage(): void {
  if (!state.workspaceId && !state.loading) {
    renderEmptyWorkspace();
    return;
  }
  document.querySelectorAll<HTMLButtonElement>('[data-page]').forEach((button) => {
    button.classList.toggle('active', button.dataset.page === state.page);
  });
  if (state.loading) {
    main.innerHTML = '<div class="loading-state"><span class="spinner" aria-label="Loading"></span></div>';
    return;
  }
  if (state.page === 'overview') main.innerHTML = renderOverview();
  else if (state.page === 'sources') main.innerHTML = renderActors('source');
  else if (state.page === 'destinations') main.innerHTML = renderActors('destination');
  else if (state.page === 'connections') main.innerHTML = renderConnections();
  else if (state.page === 'jobs') main.innerHTML = renderJobs();
  else if (state.page === 'tags') main.innerHTML = renderTags();
  else if (state.page === 'settings') main.innerHTML = renderSettings();
  else main.innerHTML = renderCatalog();
}

function renderSettings(): string {
  const notificationEvents = [
    { key: 'success', label: 'Successful syncs', description: 'Send an event when a sync completes successfully.' },
    { key: 'failure', label: 'Failed syncs', description: 'Send an event when a sync reaches a final failure.' },
    { key: 'connection_update', label: 'Connection updates', description: 'Send an event when source schema changes are applied.' },
    { key: 'connection_update_action_required', label: 'Updates requiring action', description: 'Send an event when a schema update needs review.' },
  ] as const;
  const workspace = currentWorkspace();
  return `
    <section class="page-header"><div><p class="eyebrow">Workspace</p><h1>Settings</h1><p class="page-description">Choose which workspace events to send to your webhook endpoints.</p></div></section>
    <form data-form="save-notifications" class="settings-form">
      <section class="settings-grid" aria-label="Webhook notifications">
        ${notificationEvents.map(({ key, label, description }) => {
          const webhook = workspaceWebhookSettings(workspace, key);
          return `<article class="panel webhook-setting">
            <label class="webhook-toggle" for="notification-${key}-enabled"><input id="notification-${key}-enabled" name="${key}-enabled" type="checkbox"${webhook.enabled ? ' checked' : ''}><span><strong>${label}</strong><small>${description}</small></span></label>
            <div class="form-field"><label for="notification-${key}-url">Webhook URL</label><input id="notification-${key}-url" name="${key}-url" type="url" value="${escapeHtml(webhook.url)}" placeholder="https://example.com/airbyte-events"><small>HTTP and HTTPS endpoints are supported.</small></div>
          </article>`;
        }).join('')}
      </section>
      <div class="settings-actions"><p class="form-error hidden" data-form-error></p><button class="button" type="submit">Save settings</button></div>
    </form>`;
}

function workspaceWebhookSettings(
  workspace: Workspace | undefined,
  eventType: 'success' | 'failure' | 'connection_update' | 'connection_update_action_required',
): { enabled: boolean; url: string } {
  const event = workspace?.notifications?.[eventType];
  if (typeof event !== 'object' || event === null || Array.isArray(event)) return { enabled: false, url: '' };
  const webhook = event.webhook;
  if (typeof webhook !== 'object' || webhook === null || Array.isArray(webhook)) return { enabled: false, url: '' };
  return {
    enabled: webhook.enabled === true,
    url: typeof webhook.url === 'string' ? webhook.url : '',
  };
}

function renderOverview(): string {
  const activeConnections = state.connections.filter((connection) => connection.status === 'active').length;
  const runningJobs = state.jobs.filter((job) => job.status === 'running' || job.status === 'pending').length;
  const recentJobs = [...state.jobs].sort((left, right) => right.createdAt.localeCompare(left.createdAt)).slice(0, 5);
  return `
    <section class="page-header">
      <div><p class="eyebrow">Workspace overview</p><h1>Welcome to ${escapeHtml(currentWorkspace()?.name ?? 'your workspace')}</h1><p class="page-description">Build data pipelines from the connectors in your catalog, then follow every sync from one place.</p></div>
      <button class="button" type="button" data-action="create-connection">＋ New connection</button>
    </section>
    <section class="metric-grid" aria-label="Workspace summary">
      ${metricCard('Sources', state.sources.length, 'Connected data systems', '↗')}
      ${metricCard('Destinations', state.destinations.length, 'Places your data lands', '↙')}
      ${metricCard('Active connections', activeConnections, 'Pipelines ready to sync', '⇄')}
      ${metricCard('Jobs in progress', runningJobs, 'Syncs currently running', '◷')}
    </section>
    <section class="overview-grid">
      <div><div class="section-heading"><h2>Recent sync activity</h2><button class="button button-quiet button-small" type="button" data-page="jobs">View history →</button></div>${renderJobTable(recentJobs, true)}</div>
      <div class="panel"><div class="section-heading"><h2>Quick actions</h2></div><div class="quick-actions">
        <button class="quick-action" type="button" data-action="create-actor" data-role="source"><span class="quick-action-icon">↗</span><span><strong>Add a source</strong><small>Choose where to read data from</small></span></button>
        <button class="quick-action" type="button" data-action="create-actor" data-role="destination"><span class="quick-action-icon">↙</span><span><strong>Add a destination</strong><small>Choose where your data lands</small></span></button>
        <button class="quick-action" type="button" data-action="open-catalog"><span class="quick-action-icon">⌕</span><span><strong>Browse connectors</strong><small>Explore available integrations</small></span></button>
        <button class="quick-action" type="button" data-action="manage-api-application"><span class="quick-action-icon">⌘</span><span><strong>API application</strong><small>Manage programmatic access</small></span></button>
      </div></div>
    </section>`;
}

function metricCard(label: string, value: number, note: string, icon: string): string {
  return `<article class="metric-card"><div class="metric-label">${escapeHtml(label)}</div><div class="metric-value">${value}</div><div class="metric-note">${escapeHtml(note)}</div><span class="metric-icon" aria-hidden="true">${icon}</span></article>`;
}

function renderActors(role: 'source' | 'destination'): string {
  const isSource = role === 'source';
  const title = isSource ? 'Sources' : 'Destinations';
  const description = isSource
    ? 'Manage the systems Airbyte reads data from.'
    : 'Manage the systems where Airbyte writes data.';
  const entries = isSource ? state.sources : state.destinations;
  const idKey = isSource ? 'sourceId' : 'destinationId';
  const typeKey = isSource ? 'sourceType' : 'destinationType';
  return `
    <section class="page-header"><div><p class="eyebrow">Connections</p><h1>${title}</h1><p class="page-description">${description}</p></div><div class="page-header-actions">${isSource ? '<button class="button button-secondary" type="button" data-action="manage-declarative-sources">Declarative sources</button>' : ''}<button class="button" type="button" data-action="create-actor" data-role="${role}">＋ Add ${role}</button></div></section>
    ${entries.length === 0 ? renderEmpty(title, `Add your first ${role} to start building a pipeline.`, `create-actor`, role) : `
      <section class="table-card"><div class="table-toolbar"><p>${entries.length} ${role}${entries.length === 1 ? '' : 's'} in ${escapeHtml(currentWorkspace()?.name ?? 'this workspace')}</p></div><div class="table-scroll"><table><thead><tr><th>Name</th><th>Connector</th><th>Created</th><th class="align-right">Actions</th></tr></thead><tbody>
        ${entries.map((entry) => `<tr><td class="primary-cell">${escapeHtml(entry.name)}<span class="secondary-cell">${escapeHtml(entry[idKey] ?? '')}</span></td><td>${escapeHtml(entry[typeKey] ?? 'connector')}</td><td>${formatDate(entry.createdAt)}</td><td><div class="table-actions"><button class="button button-secondary button-small" type="button" data-action="check-actor" data-role="${role}" data-id="${escapeHtml(entry[idKey] ?? '')}">Check</button><button class="button button-quiet button-small button-icon" type="button" aria-label="Edit ${escapeHtml(entry.name)}" data-action="edit-actor" data-role="${role}" data-id="${escapeHtml(entry[idKey] ?? '')}">Edit</button><button class="button button-quiet button-small button-icon" type="button" aria-label="Delete ${escapeHtml(entry.name)}" data-action="delete-actor" data-role="${role}" data-id="${escapeHtml(entry[idKey] ?? '')}">⋯</button></div></td></tr>`).join('')}
      </tbody></table></div></section>`}`;
}

function renderConnections(): string {
  const connections = state.connectionTagFilter
    ? state.connections.filter((connection) => connection.tags.some((tag) => tag.tagId === state.connectionTagFilter))
    : state.connections;
  const latestSyncByConnection = new Map<string, Job>();
  for (const job of state.jobs) {
    if (job.jobType !== 'sync') continue;
    const current = latestSyncByConnection.get(job.connectionId);
    if (!current || job.createdAt > current.createdAt
      || (job.createdAt === current.createdAt && job.jobId > current.jobId)) {
      latestSyncByConnection.set(job.connectionId, job);
    }
  }
  return `
    <section class="page-header"><div><p class="eyebrow">Pipelines</p><h1>Connections</h1><p class="page-description">Combine a source and destination, choose streams, and run reliable syncs.</p></div><button class="button" type="button" data-action="create-connection">＋ New connection</button></section>
    ${state.connections.length === 0 ? renderEmpty('Create your first connection', 'Select a source and a destination to create your first data pipeline.', 'create-connection') : `
      <section class="table-card"><div class="table-toolbar"><p>${connections.length} connection${connections.length === 1 ? '' : 's'}${state.connectionTagFilter ? ' with this tag' : ' in this workspace'}</p><label class="tag-filter"><span>Filter by tag</span><select data-connection-tag-filter><option value="">All tags</option>${state.tags.map((tag) => `<option value="${escapeHtml(tag.tagId)}"${tag.tagId === state.connectionTagFilter ? ' selected' : ''}>${escapeHtml(tag.name)}</option>`).join('')}</select></label></div><div class="table-scroll"><table><thead><tr><th>Connection</th><th>Source</th><th>Destination</th><th>Schedule</th><th>Status</th><th>Latest sync</th><th>Tags</th><th class="align-right">Actions</th></tr></thead><tbody>
        ${connections.length === 0 ? '<tr><td colspan="8" class="empty-inline">No connections match this tag.</td></tr>' : connections.map((connection) => `<tr><td class="primary-cell">${escapeHtml(connection.name)}<span class="secondary-cell">${escapeHtml(connection.connectionId)}</span>${connection.schemaChangesPending ? '<span class="secondary-cell">Schema changes ready to review</span>' : ''}</td><td>${escapeHtml(actorName(state.sources, connection.sourceId))}</td><td>${escapeHtml(actorName(state.destinations, connection.destinationId))}</td><td>${escapeHtml(formatSchedule(connection.schedule))}</td><td>${statusBadge(connection.status)}</td><td>${renderLatestSyncStatus(latestSyncByConnection.get(connection.connectionId))}</td><td><div class="connection-tag-cell">${connection.tags.map((tag) => `<span class="connection-tag"><span class="tag-swatch" style="--tag-color:#${escapeHtml(tag.color)}"></span>${escapeHtml(tag.name)}</span>`).join('')}<button class="button button-quiet button-small" type="button" data-action="edit-connection-tags" data-id="${escapeHtml(connection.connectionId)}">${connection.tags.length > 0 ? 'Edit tags' : 'Add tag'}</button></div></td><td><div class="table-actions"><button class="button button-secondary button-small" type="button" data-action="sync-now" data-id="${escapeHtml(connection.connectionId)}">Sync now</button><button class="button button-quiet button-small button-icon" type="button" aria-label="More actions for ${escapeHtml(connection.name)}" data-action="connection-menu" data-id="${escapeHtml(connection.connectionId)}">⋯</button></div></td></tr>`).join('')}
      </tbody></table></div></section>`}`;
}

function renderLatestSyncStatus(job: Job | undefined): string {
  if (!job) return '<span class="secondary-cell">No syncs yet</span>';
  return `<div class="latest-sync-status">${jobStatusBadge(job)}<span class="secondary-cell">${formatDate(job.endedAt ?? job.startedAt ?? job.createdAt)}</span></div>`;
}

function renderJobs(): string {
  const jobs = [...state.jobs].sort((left, right) => right.createdAt.localeCompare(left.createdAt));
  return `
    <section class="page-header"><div><p class="eyebrow">Operations</p><h1>Sync history</h1><p class="page-description">Review job status, records processed, and recent pipeline activity.</p></div><button class="button button-secondary" type="button" data-action="refresh-data">↻ Refresh</button></section>
    ${jobs.length === 0 ? renderEmpty('No sync jobs yet', 'Start a sync from one of your active connections to see its run history here.', 'open-connections') : renderJobTable(jobs, false)}`;
}

function renderTags(): string {
  return `
    <section class="page-header"><div><p class="eyebrow">Workspace</p><h1>Tags</h1><p class="page-description">Create color-coded labels for connections. ${state.tags.length} of 100 tags used.</p></div><button class="button" type="button" data-action="create-tag"${state.tags.length >= 100 ? ' disabled' : ''}>＋ New tag</button></section>
    ${state.tags.length === 0 ? renderEmpty('Create your first tag', 'Add a name and color to organize workspace connections.', 'create-tag') : `
      <section class="table-card"><div class="table-toolbar"><p>${state.tags.length} tag${state.tags.length === 1 ? '' : 's'} in ${escapeHtml(currentWorkspace()?.name ?? 'this workspace')}</p></div><div class="table-scroll"><table><thead><tr><th>Tag</th><th>Color</th><th class="align-right">Actions</th></tr></thead><tbody>
        ${state.tags.map((tag) => `<tr><td class="primary-cell"><span class="tag-swatch" style="--tag-color:#${escapeHtml(tag.color)}"></span>${escapeHtml(tag.name)}<span class="secondary-cell">${escapeHtml(tag.tagId)}</span></td><td><span class="tag-color-value">#${escapeHtml(tag.color)}</span></td><td><div class="table-actions"><button class="button button-quiet button-small" type="button" data-action="edit-tag" data-id="${escapeHtml(tag.tagId)}">Edit</button><button class="button button-quiet button-small" type="button" data-action="delete-tag" data-id="${escapeHtml(tag.tagId)}">Delete</button></div></td></tr>`).join('')}
      </tbody></table></div></section>`}`;
}

function renderJobTable(jobs: Job[], compact: boolean): string {
  if (jobs.length === 0) {
    return `<div class="panel empty-inline"><p>No sync activity yet.</p><button class="button button-secondary button-small" type="button" data-page="connections">View connections</button></div>`;
  }
  return `<section class="table-card"><div class="table-scroll"><table><thead><tr><th>Job</th><th>Connection</th><th>Status</th><th>${compact ? 'Started' : 'Created'}</th>${compact ? '' : '<th>Records</th>'}<th class="align-right">Actions</th></tr></thead><tbody>
    ${jobs.map((job) => `<tr><td class="primary-cell">${escapeHtml(capitalize(job.jobType))}<span class="secondary-cell">${escapeHtml(job.jobId)}</span></td><td>${escapeHtml(connectionName(job.connectionId))}</td><td>${jobStatusBadge(job)}</td><td>${formatDate(job.startedAt ?? job.createdAt)}</td>${compact ? '' : `<td>${formatNumber(job.result?.recordsCommitted ?? job.result?.recordsRead)}</td>`}<td><div class="table-actions"><button class="button button-quiet button-small" type="button" data-action="job-details" data-id="${escapeHtml(job.jobId)}">Details</button>${canCancel(job) ? `<button class="button button-quiet button-small" type="button" data-action="cancel-job" data-id="${escapeHtml(job.jobId)}">Cancel</button>` : ''}</div></td></tr>`).join('')}
  </tbody></table></div></section>`;
}

async function openJobDetails(jobId: string): Promise<void> {
  showModal(
    'Loading job details',
    `Loading ${connectionName(state.jobs.find((job) => job.jobId === jobId)?.connectionId ?? '')}.`,
    '<div class="loading-state"><span class="spinner" aria-label="Loading job details"></span></div>',
  );
  try {
    const [job, attempts, initialEvents] = await Promise.all([
      api<Job>(`/jobs/${encodeURIComponent(jobId)}`),
      api<JobAttempt[]>(`/jobs/${encodeURIComponent(jobId)}/attempts`),
      api<JobEventPage>(`/jobs/${encodeURIComponent(jobId)}/events?limit=100`),
    ]);
    const events = initialEvents.total > initialEvents.limit
      ? await api<JobEventPage>(
        `/jobs/${encodeURIComponent(jobId)}/events?limit=100&offset=${Math.max(0, initialEvents.total - initialEvents.limit)}`,
      )
      : initialEvents;
    const detailedJob = { ...job, attempts };
    showModal(
      `${capitalize(job.jobType)} job`,
      `Connection: ${connectionName(job.connectionId)} · ${job.jobId}`,
      renderJobDetails(detailedJob, events.data, events.total),
    );
  } catch (error) {
    showModal(
      'Job details unavailable',
      'Job information could not be loaded.',
      `<div class="modal-body"><p class="form-error">${escapeHtml(errorMessage(error))}</p><div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Close</button></div></div>`,
    );
  }
}

function renderJobDetails(job: Job, events: JobEvent[], totalEvents: number): string {
  const attempts = job.attempts ?? [];
  return `<div class="modal-body job-detail-body">
    <section class="job-detail-summary">
      <div><span>Job status</span>${jobStatusBadge(job)}</div>
      ${job.cancelRequestedAt ? `<div><span>Cancellation requested</span><strong>${formatDate(job.cancelRequestedAt)}</strong></div>` : ''}
      <div><span>Created</span><strong>${formatDate(job.createdAt)}</strong></div>
      <div><span>Started</span><strong>${formatDate(job.startedAt)}</strong></div>
      <div><span>Ended</span><strong>${formatDate(job.endedAt)}</strong></div>
      <div><span>Records read</span><strong>${formatNumber(job.result?.recordsRead)}</strong></div>
      <div><span>Records committed</span><strong>${formatNumber(job.result?.recordsCommitted)}</strong></div>
      <div><span>Records rejected</span><strong>${formatNumber(job.result?.recordsRejected)}</strong></div>
      <div><span>Checkpoints</span><strong>${formatNumber(job.result?.checkpointsCommitted)}</strong></div>
    </section>
    ${job.result?.recordCountsScope === 'checkpointed' || attempts.some((attempt) => attempt.recordCountsScope === 'checkpointed') ? '<p class="action-summary">Socket record totals include available checkpoint statistics. Records after the last checkpoint may be outside these totals.</p>' : ''}
    ${job.refreshMode ? `<p class="action-summary">Refresh behavior: ${job.refreshMode === 'remove_records' ? 'Remove earlier records' : 'Retain earlier records'}.</p>` : ''}
    ${job.streamDescriptors?.length ? `<p class="action-summary">Selected streams: ${job.streamDescriptors.map((stream) => `${stream.namespace ? `${escapeHtml(stream.namespace)}.` : ''}${escapeHtml(stream.name)}`).join(', ')}</p>` : ''}
    ${job.errorMessage ? `<p class="form-error">${escapeHtml(job.errorMessage)}</p>` : ''}
    <section class="job-detail-section"><div class="job-detail-heading"><h3>Attempts</h3><span>${attempts.length} total</span></div>
      ${attempts.length === 0 ? '<p class="discovery-hint">No attempts have started.</p>' : `<div class="table-scroll"><table><thead><tr><th>Attempt</th><th>Status</th><th>Started</th><th>Records</th><th>Checkpoints</th></tr></thead><tbody>${attempts.map((attempt) => `<tr><td>${attempt.attemptNumber}</td><td>${statusBadge(attempt.status)}</td><td>${formatDate(attempt.startedAt)}${attempt.endedAt ? `<span class="secondary-cell">Ended ${formatDate(attempt.endedAt)}</span>` : ''}${attempt.errorMessage ? `<span class="secondary-cell">${escapeHtml(attempt.failureType ?? 'Error')}: ${escapeHtml(attempt.errorMessage)}</span>` : ''}</td><td>${formatNumber(attempt.recordsCommitted)} committed<span class="secondary-cell">${formatNumber(attempt.recordsRead)} read · ${formatNumber(attempt.recordsRejected)} rejected</span></td><td>${formatNumber(attempt.checkpointsCommitted)}</td></tr>`).join('')}</tbody></table></div>`}
    </section>
    <section class="job-detail-section"><div class="job-detail-heading"><div><h3>Connector events</h3><p>Showing the latest ${Math.min(events.length, totalEvents)} of ${totalEvents} events.</p></div><button class="button button-secondary button-small" type="button" data-action="refresh-job-details" data-id="${escapeHtml(job.jobId)}">Refresh</button></div>
      ${events.length === 0 ? '<p class="discovery-hint">No connector events have been recorded.</p>' : `<div class="job-event-list">${events.map((event) => {
        const detail = jobEventDetail(event);
        return `<article class="job-event"><div class="job-event-meta"><strong>${escapeHtml(detail.title)}</strong><time>${formatDate(event.createdAt)}</time>${event.attemptNumber === undefined ? '' : `<span>Attempt ${event.attemptNumber}</span>`}</div><pre>${escapeHtml(detail.content)}</pre></article>`;
      }).join('')}</div>`}
    </section>
    <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Done</button></div>
  </div>`;
}

function jobEventDetail(event: JobEvent): { title: string; content: string } {
  const envelope = event.message;
  if (envelope.type === 'LOG' && isObject(envelope.log)) {
    const level = typeof envelope.log.level === 'string' ? envelope.log.level : 'LOG';
    const content = [envelope.log.message, envelope.log.stack_trace]
      .filter((value): value is string => typeof value === 'string' && value.length > 0)
      .join('\n');
    return { title: level, content };
  }
  if (envelope.type === 'TRACE' && isObject(envelope.trace)) {
    const trace = envelope.trace;
    const traceType = typeof trace.type === 'string' ? trace.type : 'TRACE';
    if (isObject(trace.error)) {
      const content = [trace.error.message, trace.error.internal_message, trace.error.stack_trace]
        .filter((value): value is string => typeof value === 'string' && value.length > 0)
        .join('\n');
      return { title: `Error trace${typeof trace.error.failure_type === 'string' ? ` · ${trace.error.failure_type}` : ''}`, content };
    }
    if (isObject(trace.stream_status)) {
      const descriptor = isObject(trace.stream_status.stream_descriptor) ? trace.stream_status.stream_descriptor : {};
      const streamName = typeof descriptor.name === 'string' ? descriptor.name : 'Stream';
      const status = typeof trace.stream_status.status === 'string' ? trace.stream_status.status : 'updated';
      return { title: `Stream ${status.toLowerCase()}`, content: streamName };
    }
    return { title: `${traceType} trace`, content: JSON.stringify(trace, null, 2) };
  }
  return {
    title: typeof envelope.type === 'string' ? envelope.type : 'Event',
    content: JSON.stringify(envelope, null, 2),
  };
}

function renderCatalog(): string {
  const entries = state.catalog;
  return `
    <section class="page-header"><div><p class="eyebrow">Discover</p><h1>Connector catalog</h1><p class="page-description">Explore available integrations and add them to this workspace.</p></div></section>
    <section class="section-heading catalog-controls"><div class="segmented-control" role="group" aria-label="Connector type"><button type="button" data-action="catalog-role" data-role="source" class="${state.catalogRole === 'source' ? 'active' : ''}">Sources</button><button type="button" data-action="catalog-role" data-role="destination" class="${state.catalogRole === 'destination' ? 'active' : ''}">Destinations</button></div><input class="search-field" id="catalog-search" type="search" placeholder="Search connectors" value="${escapeHtml(state.catalogSearch)}" aria-label="Search connectors"></section>
    ${state.catalogLoading ? '<div class="loading-state"><span class="spinner" aria-label="Loading connectors"></span></div>' : entries.length === 0 ? renderEmpty('No connectors found', 'Try another search or choose a different connector category.', '', '') : `<section class="catalog-grid">${entries.map((entry) => renderCatalogCard(entry)).join('')}</section>`}`;
}

function renderCatalogCard(entry: ConnectorEntry): string {
  const role = entry.role;
  return `<article class="catalog-card"><div class="catalog-card-top"><div class="connector-avatar" aria-hidden="true">${escapeHtml(entry.name.slice(0, 1).toUpperCase())}</div><div><h2>${escapeHtml(entry.name)}</h2><span class="secondary-cell">${escapeHtml(entry.connectorName)} · ${escapeHtml(entry.releaseStage ?? 'Connector')}</span></div></div><p>${escapeHtml(entry.dockerRepository)}:${escapeHtml(entry.dockerImageTag)}</p><div class="catalog-card-actions"><button class="button button-secondary button-small" type="button" data-action="create-from-catalog" data-id="${escapeHtml(entry.definitionId)}" data-role="${role}">＋ Add ${role}</button></div></article>`;
}

function renderEmpty(title: string, description: string, action: string, role = ''): string {
  return `<section class="table-card empty-state"><span class="empty-icon" aria-hidden="true">✦</span><h2>${escapeHtml(title)}</h2><p>${escapeHtml(description)}</p>${action ? `<button class="button" type="button" data-action="${escapeHtml(action)}"${role ? ` data-role="${escapeHtml(role)}"` : ''}>Get started</button>` : ''}</section>`;
}

function renderEmptyWorkspace(): void {
  main.innerHTML = `
    <section class="page-header"><div><p class="eyebrow">Setup</p><h1>Create a workspace</h1><p class="page-description">Workspaces organize your sources, destinations, and connections.</p></div></section>
    <section class="panel onboarding-panel"><form data-form="create-workspace"><div class="form-field"><label for="new-workspace-name">Workspace name</label><input id="new-workspace-name" name="name" required maxlength="100" placeholder="Analytics team"></div><button class="button" type="submit">Create workspace</button></form></section>`;
}

function renderLogin(message = 'Sign in with the API application configured for this control plane.'): void {
  setApiStatus('Authentication required', 'error');
  logoutButton.classList.add('hidden');
  main.innerHTML = `
    <div class="login-wrap"><section class="login-card"><div class="brand"><span class="brand-mark" aria-hidden="true"><span></span><span></span><span></span></span><span>airbyte</span><span class="brand-edition">TS</span></div><p class="eyebrow">Secure API access</p><h1>Connect to your workspace</h1><p class="page-description">${escapeHtml(message)}</p><form data-form="login"><div class="form-field"><label for="client-id">Client ID</label><input id="client-id" name="clientId" autocomplete="username" required></div><div class="form-field"><label for="client-secret">Client secret</label><input id="client-secret" name="clientSecret" type="password" autocomplete="current-password" required></div><p class="form-error hidden" data-form-error></p><button class="button" type="submit">Continue</button></form><p class="login-note">Credentials stay in this page session and refresh the short-lived access token as needed.</p></section></div>`;
}

function renderApplicationBootstrap(): void {
  setApiStatus('Create API application', '');
  logoutButton.classList.add('hidden');
  main.innerHTML = `
    <div class="login-wrap"><section class="login-card"><div class="brand"><span class="brand-mark" aria-hidden="true"><span></span><span></span><span></span></span><span>airbyte</span><span class="brand-edition">TS</span></div><p class="eyebrow">Workspace setup</p><h1>Create the first API application</h1><p class="page-description">Create client credentials to secure API access and open the workbench.</p><form data-form="create-application"><div class="form-field"><label for="application-name">Application name</label><input id="application-name" name="name" autocomplete="organization" required maxlength="100" placeholder="Data operations"></div><p class="form-error hidden" data-form-error></p><button class="button" type="submit">Create application</button></form></section></div>`;
}

function renderErrorPage(message: string): void {
  main.innerHTML = `<section class="page-header"><div><p class="eyebrow">Control plane</p><h1>Workspace data could not load</h1><p class="page-description">${escapeHtml(message)}</p></div><button class="button" type="button" data-action="refresh-data">Retry</button></section>`;
}

async function openCreateActor(role: 'source' | 'destination', preferredId?: string): Promise<void> {
  showModal(
    `Add ${role}`,
    'Choose a connector and configure it for this workspace.',
    '<div class="loading-state"><span class="spinner" aria-label="Loading connectors"></span></div>',
  );
  try {
    const [entries, definitions] = await Promise.all([
      allPages<ConnectorEntry>(`/connector_catalog?role=${role}&limit=100`),
      role === 'source' ? listDeclarativeSourceDefinitions() : Promise.resolve([]),
    ]);
    const selected = preferredId ?? 'builtin:jsonl-file';
    modal.innerHTML = modalFrame(
      `Add ${role}`,
      `Create a ${role} in ${currentWorkspace()?.name ?? 'this workspace'}.`,
      `<form data-form="create-actor" data-role="${role}" class="modal-body">
        <div class="form-field"><label for="actor-name">Name</label><input id="actor-name" name="name" required maxlength="150" placeholder="${role === 'source' ? 'Production database' : 'Analytics warehouse'}"></div>
        <div class="form-field"><label for="connector-choice">Connector</label><select id="connector-choice" name="connectorId" data-connector-choice><option value="builtin:jsonl-file"${selected === 'builtin:jsonl-file' ? ' selected' : ''}>JSONL file</option><option value="builtin:csv-file"${selected === 'builtin:csv-file' ? ' selected' : ''}>CSV file</option><option value="builtin:kafka"${selected === 'builtin:kafka' ? ' selected' : ''}>Apache Kafka</option><option value="builtin:bigquery"${selected === 'builtin:bigquery' ? ' selected' : ''}>Google BigQuery</option><option value="builtin:mongodb"${selected === 'builtin:mongodb' ? ' selected' : ''}>MongoDB</option><option value="builtin:snowflake"${selected === 'builtin:snowflake' ? ' selected' : ''}>Snowflake</option><option value="builtin:clickhouse"${selected === 'builtin:clickhouse' ? ' selected' : ''}>ClickHouse</option>${role === 'destination' ? `<option value="builtin:s3-data-lake"${selected === 'builtin:s3-data-lake' ? ' selected' : ''}>S3 Data Lake (Iceberg)</option>` : ''}${role === 'source' ? `<option value="builtin:s3"${selected === 'builtin:s3' ? ' selected' : ''}>Amazon S3</option>${selected === 'builtin:s3-file' ? '<option value="builtin:s3-file" selected>Amazon S3 files</option>' : ''}<option value="builtin:gcs-file"${selected === 'builtin:gcs-file' ? ' selected' : ''}>Google Cloud Storage</option><option value="builtin:azure-blob-file"${selected === 'builtin:azure-blob-file' ? ' selected' : ''}>Azure Blob Storage</option><option value="builtin:sftp-file"${selected === 'builtin:sftp-file' ? ' selected' : ''}>SFTP</option>` : ''}${definitions.length > 0 ? `<optgroup label="Declarative sources">${definitions.map((definition) => `<option value="declarative:${escapeHtml(definition.id)}"${`declarative:${definition.id}` === selected ? ' selected' : ''}>${escapeHtml(definition.name)} · v${definition.version}</option>`).join('')}</optgroup>` : ''}${entries.map((entry) => `<option value="${escapeHtml(entry.definitionId)}"${entry.definitionId === selected ? ' selected' : ''}>${escapeHtml(entry.name)} · ${escapeHtml(entry.connectorType)}</option>`).join('')}</select></div>
        <div id="actor-config-fields" class="schema-fields"><div class="loading-state"><span class="spinner" aria-label="Loading configuration"></span></div></div>
        <p class="form-error hidden" data-form-error></p>
        <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit">Add ${role}</button></div>
      </form>`,
    );
    if (role === 'source') {
      const duckdbOption = document.createElement('option');
      duckdbOption.value = 'builtin:duckdb';
      duckdbOption.textContent = 'DuckDB';
      duckdbOption.selected = selected === 'builtin:duckdb';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(duckdbOption);
      const airbyteOption = document.createElement('option');
      airbyteOption.value = 'builtin:airbyte';
      airbyteOption.textContent = 'Airbyte metadata';
      airbyteOption.selected = selected === 'builtin:airbyte';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(airbyteOption);
      const redshiftOption = document.createElement('option');
      redshiftOption.value = 'builtin:redshift';
      redshiftOption.textContent = 'Amazon Redshift';
      redshiftOption.selected = selected === 'builtin:redshift';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(redshiftOption);
      const sentryOption = document.createElement('option');
      sentryOption.value = 'builtin:sentry';
      sentryOption.textContent = 'Sentry';
      sentryOption.selected = selected === 'builtin:sentry';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(sentryOption);
      const gitlabOption = document.createElement('option');
      gitlabOption.value = 'builtin:gitlab';
      gitlabOption.textContent = 'GitLab';
      gitlabOption.selected = selected === 'builtin:gitlab';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(gitlabOption);
      const googleAnalyticsOption = document.createElement('option');
      googleAnalyticsOption.value = 'builtin:google-analytics-data-api';
      googleAnalyticsOption.textContent = 'Google Analytics 4';
      googleAnalyticsOption.selected = selected === 'builtin:google-analytics-data-api';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(googleAnalyticsOption);
      const linearOption = document.createElement('option');
      linearOption.value = 'builtin:linear';
      linearOption.textContent = 'Linear';
      linearOption.selected = selected === 'builtin:linear';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(linearOption);
      const amplitudeOption = document.createElement('option');
      amplitudeOption.value = 'builtin:amplitude';
      amplitudeOption.textContent = 'Amplitude';
      amplitudeOption.selected = selected === 'builtin:amplitude';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(amplitudeOption);
      const mixpanelOption = document.createElement('option');
      mixpanelOption.value = 'builtin:mixpanel';
      mixpanelOption.textContent = 'Mixpanel';
      mixpanelOption.selected = selected === 'builtin:mixpanel';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(mixpanelOption);

      const posthogOption = document.createElement('option');
      posthogOption.value = 'builtin:posthog';
      posthogOption.textContent = 'PostHog';
      posthogOption.selected = selected === 'builtin:posthog';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(posthogOption);

      const facebookMarketingOption = document.createElement('option');
      facebookMarketingOption.value = 'builtin:facebook-marketing';
      facebookMarketingOption.textContent = 'Facebook Marketing';
      facebookMarketingOption.selected = selected === 'builtin:facebook-marketing';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(facebookMarketingOption);

      const tiktokMarketingOption = document.createElement('option');
      tiktokMarketingOption.value = 'builtin:tiktok-marketing';
      tiktokMarketingOption.textContent = 'TikTok Marketing';
      tiktokMarketingOption.selected = selected === 'builtin:tiktok-marketing';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(tiktokMarketingOption);

      const amazonAdsOption = document.createElement('option');
      amazonAdsOption.value = 'builtin:amazon-ads';
      amazonAdsOption.textContent = 'Amazon Ads';
      amazonAdsOption.selected = selected === 'builtin:amazon-ads';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(amazonAdsOption);

      const amazonSellerPartnerOption = document.createElement('option');
      amazonSellerPartnerOption.value = 'builtin:amazon-seller-partner';
      amazonSellerPartnerOption.textContent = 'Amazon Seller Partner';
      amazonSellerPartnerOption.selected = selected === 'builtin:amazon-seller-partner';
      modal.querySelector<HTMLSelectElement>('[data-connector-choice]')?.append(amazonSellerPartnerOption);
    }
    if (role === 'destination') {
      const choice = modal.querySelector<HTMLSelectElement>('[data-connector-choice]');
      if (choice) {
        const duckdbOption = document.createElement('option');
        duckdbOption.value = 'builtin:duckdb';
        duckdbOption.textContent = 'DuckDB';
        duckdbOption.selected = selected === 'builtin:duckdb';
        choice.append(duckdbOption);
        const option = document.createElement('option');
        option.value = 'builtin:s3';
        option.textContent = 'Amazon S3';
        option.selected = selected === 'builtin:s3';
        choice.append(option);
        const gcsOption = document.createElement('option');
        gcsOption.value = 'builtin:gcs';
        gcsOption.textContent = 'Google Cloud Storage';
        gcsOption.selected = selected === 'builtin:gcs';
        choice.append(gcsOption);
        const azureBlobOption = document.createElement('option');
        azureBlobOption.value = 'builtin:azure-blob';
        azureBlobOption.textContent = 'Azure Blob Storage';
        azureBlobOption.selected = selected === 'builtin:azure-blob';
        choice.append(azureBlobOption);
        const sftpOption = document.createElement('option');
        sftpOption.value = 'builtin:sftp';
        sftpOption.textContent = 'SFTP';
        sftpOption.selected = selected === 'builtin:sftp';
        choice.append(sftpOption);
        const redshiftOption = document.createElement('option');
        redshiftOption.value = 'builtin:redshift';
        redshiftOption.textContent = 'Amazon Redshift';
        redshiftOption.selected = selected === 'builtin:redshift';
        choice.append(redshiftOption);
      }
    }
    const form = modal.querySelector<HTMLFormElement>('[data-form="create-actor"]');
    if (form) await updateActorSchemaForm(form);
  } catch (error) {
    closeModal();
    showError(error);
  }
}

function declarativeSourceDefinitionsPath(definitionId?: string): string {
  const collection = `/workspaces/${encodeURIComponent(state.workspaceId)}/definitions/declarative_sources`;
  return definitionId === undefined ? collection : `${collection}/${encodeURIComponent(definitionId)}`;
}

function declarativeSourceBuilderActionPath(action: 'parse' | 'format'): string {
  return `${declarativeSourceDefinitionsPath()}/${action}`;
}

async function listDeclarativeSourceDefinitions(): Promise<DeclarativeSourceDefinition[]> {
  return allPages<DeclarativeSourceDefinition>(`${declarativeSourceDefinitionsPath()}?limit=100`);
}

async function openDeclarativeDefinitions(): Promise<void> {
  showModal(
    'Declarative source definitions',
    `Build reusable API sources for ${currentWorkspace()?.name ?? 'this workspace'}.`,
    '<div class="loading-state"><span class="spinner" aria-label="Loading definitions"></span></div>',
  );
  try {
    const definitions = await listDeclarativeSourceDefinitions();
    modal.innerHTML = modalFrame(
      'Declarative source definitions',
      `Build reusable API sources for ${currentWorkspace()?.name ?? 'this workspace'}.`,
      `<div class="modal-body">
        ${definitions.length === 0
          ? '<section class="empty-inline panel"><h3>No declarative sources yet</h3><p>Create a manifest once, then use it for source connections in this workspace.</p></section>'
          : `<section class="table-card"><div class="table-scroll"><table><thead><tr><th>Name</th><th>Version</th><th class="align-right">Actions</th></tr></thead><tbody>${definitions.map((definition) => `<tr><td class="primary-cell">${escapeHtml(definition.name)}<span class="secondary-cell">${escapeHtml(definition.id)}</span></td><td>v${definition.version}</td><td><div class="table-actions"><button class="button button-secondary button-small" type="button" data-action="edit-declarative-source" data-id="${escapeHtml(definition.id)}">Edit manifest</button><button class="button button-quiet button-small" type="button" data-action="delete-declarative-source" data-id="${escapeHtml(definition.id)}">Delete</button></div></td></tr>`).join('')}</tbody></table></div></section>`}
        <p class="definition-help">A manifest describes the HTTP requests, records, schema, and configuration for an API source.</p>
        <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Done</button><button class="button" type="button" data-action="create-declarative-source">＋ New definition</button></div>
      </div>`,
    );
  } catch (error) {
    closeModal();
    showError(error);
  }
}

function starterDeclarativeManifest(): JsonObject {
  return {
    version: '1.0.0',
    type: 'DeclarativeSource',
    check: { type: 'CheckStream', stream_names: ['users'] },
    streams: [{
      type: 'DeclarativeStream',
      name: 'users',
      schema_loader: {
        type: 'InlineSchemaLoader',
        schema: { type: 'object', properties: { id: { type: 'string' } } },
      },
      retriever: {
        type: 'SimpleRetriever',
        requester: {
          type: 'HttpRequester',
          url_base: 'https://api.example.com',
          path: '/v1/users',
          authenticator: { type: 'BearerAuthenticator', api_token: "{{ config['api_token'] }}" },
        },
        record_selector: {
          type: 'RecordSelector',
          extractor: { type: 'DpathExtractor', field_path: ['data'] },
        },
      },
    }],
    spec: {
      type: 'Spec',
      connection_specification: {
        type: 'object',
        required: ['api_token'],
        properties: { api_token: { type: 'string', airbyte_secret: true } },
      },
    },
  };
}

function starterDeclarativeBuilderState(): DeclarativeBuilderState {
  return {
    baseUrl: 'https://api.example.com',
    version: '1.0.0',
    auth: 'bearer',
    credentialField: 'api_token',
    requestField: 'X-API-Key',
    usernameField: 'username',
    passwordField: 'password',
    streams: [{
      name: 'users',
      path: '/v1/users',
      httpMethod: 'GET',
      recordPath: 'data',
      schemaJson: JSON.stringify({ type: 'object', properties: { id: { type: 'string' } } }, null, 2),
      requestParametersJson: '{}',
      requestHeadersJson: '{}',
      requestBody: 'none',
      requestBodyJson: '{}',
      pagination: 'none',
      pageSize: '100',
      pageSizeInjection: 'request_parameter',
      pageSizeFieldName: 'limit',
      pageSizeFieldPath: '',
      pageTokenInjection: 'request_parameter',
      pageTokenFieldName: 'offset',
      pageTokenFieldPath: '',
      startFromPage: '0',
      injectOnFirstRequest: false,
      cursorValue: '',
      stopCondition: '',
    }],
  };
}

function renderDeclarativeBuilderFields(builder: DeclarativeBuilderState): string {
  return `<input type="hidden" name="builderManifestVersion" value="${escapeHtml(builder.version)}"><div class="form-field"><label for="builder-base-url">API base URL</label><input id="builder-base-url" name="builderBaseUrl" type="url" value="${escapeHtml(builder.baseUrl)}" required></div>
    <div class="form-field"><label for="builder-auth">Authentication</label><select id="builder-auth" name="builderAuth" data-builder-auth><option value="none"${builder.auth === 'none' ? ' selected' : ''}>No authentication</option><option value="bearer"${builder.auth === 'bearer' ? ' selected' : ''}>Bearer token</option><option value="api_key"${builder.auth === 'api_key' ? ' selected' : ''}>API key in header</option><option value="basic"${builder.auth === 'basic' ? ' selected' : ''}>Username and password</option></select></div>
    <div class="builder-auth-fields" data-builder-auth-fields="token"${builder.auth === 'bearer' || builder.auth === 'api_key' ? '' : ' hidden'}><div class="form-row"><div class="form-field"><label for="builder-credential-field">Configuration field</label><input id="builder-credential-field" name="builderCredentialField" value="${escapeHtml(builder.credentialField)}" pattern="[A-Za-z_][A-Za-z0-9_]*" required></div><div class="form-field" data-builder-api-key-field${builder.auth === 'api_key' ? '' : ' hidden'}><label for="builder-request-field">Header name</label><input id="builder-request-field" name="builderRequestField" value="${escapeHtml(builder.requestField)}"${builder.auth === 'api_key' ? ' required' : ' disabled'}></div></div></div>
    <div class="builder-auth-fields" data-builder-auth-fields="basic"${builder.auth === 'basic' ? '' : ' hidden'}><div class="form-row"><div class="form-field"><label for="builder-username-field">Username field</label><input id="builder-username-field" name="builderUsernameField" value="${escapeHtml(builder.usernameField)}" pattern="[A-Za-z_][A-Za-z0-9_]*"${builder.auth === 'basic' ? ' required' : ' disabled'}></div><div class="form-field"><label for="builder-password-field">Password field</label><input id="builder-password-field" name="builderPasswordField" value="${escapeHtml(builder.passwordField)}" pattern="[A-Za-z_][A-Za-z0-9_]*"${builder.auth === 'basic' ? ' required' : ' disabled'}></div></div></div>
    <section class="builder-streams"><div class="stream-discovery-heading"><div><span class="field-label">Streams</span><small>Define an API request and record schema for each stream.</small></div><button class="button button-secondary button-small" type="button" data-action="builder-add-stream">＋ Add stream</button></div><div data-builder-stream-list>${builder.streams.map((stream, index) => renderDeclarativeBuilderStream(stream, index, builder.streams.length)).join('')}</div></section>`;
}

let declarativeBuilderStreamSequence = 0;

function renderBuilderInjectionOptions(
  selected: DeclarativeBuilderInjection | 'none',
  allowNone: boolean,
  allowRequestPath: boolean,
): string {
  const options: Array<[DeclarativeBuilderInjection | 'none', string]> = [
    ['none', 'Do not inject'],
    ['request_parameter', 'Query parameter'],
    ['header', 'Header'],
    ['body_data', 'Form body'],
    ['body_json', 'JSON body'],
    ['request_path', 'Request URL path'],
  ];
  return options.filter(([value]) => (
    (allowNone || value !== 'none') && (allowRequestPath || value !== 'request_path')
  )).map(([value, label]) => (
    `<option value="${value}"${selected === value ? ' selected' : ''}${value === 'request_path' && !allowRequestPath ? ' disabled' : ''}>${label}</option>`
  )).join('');
}

function renderDeclarativeBuilderStream(
  stream: DeclarativeBuilderStream,
  index: number,
  streamCount: number,
): string {
  const methods = ['GET', 'POST', 'PUT', 'DELETE'];
  const idPrefix = `builder-stream-${++declarativeBuilderStreamSequence}`;
  const pageInjection = renderBuilderInjectionOptions(stream.pageSizeInjection, true, false);
  const tokenInjection = renderBuilderInjectionOptions(stream.pageTokenInjection, false, true);
  return `<fieldset class="schema-group builder-stream" data-builder-stream-row data-builder-pagination-current="${stream.pagination}"><legend>${escapeHtml(stream.name || `Stream ${index + 1}`)}</legend>
    <div class="form-row"><div class="form-field"><label for="${idPrefix}-name">Stream name</label><input id="${idPrefix}-name" name="builderStreamName" value="${escapeHtml(stream.name)}" required maxlength="150"></div><div class="form-field"><label for="${idPrefix}-method">HTTP method</label><select id="${idPrefix}-method" name="builderStreamMethod">${methods.map((method) => `<option value="${method}"${stream.httpMethod === method ? ' selected' : ''}>${method}</option>`).join('')}</select></div></div>
    <div class="form-row"><div class="form-field"><label for="${idPrefix}-path">Endpoint path</label><input id="${idPrefix}-path" name="builderStreamPath" value="${escapeHtml(stream.path)}" required placeholder="/v1/users"></div><div class="form-field"><label for="${idPrefix}-record-path">Record path</label><input id="${idPrefix}-record-path" name="builderRecordPath" value="${escapeHtml(stream.recordPath)}" placeholder="data"></div></div>
    <div class="form-field"><label for="${idPrefix}-schema">JSON schema</label><textarea id="${idPrefix}-schema" name="builderSchemaJson" rows="7" required spellcheck="false">${escapeHtml(stream.schemaJson)}</textarea></div>
    <details class="builder-options" data-builder-options-section><summary>Request options</summary><div class="builder-options-content">
      <div class="form-field"><label for="${idPrefix}-parameters">Query parameters (JSON)</label><textarea id="${idPrefix}-parameters" name="builderRequestParameters" rows="4" spellcheck="false">${escapeHtml(stream.requestParametersJson)}</textarea><small>Use a JSON object. String values can include Jinja expressions.</small></div>
      <div class="form-field"><label for="${idPrefix}-headers">Request headers (JSON)</label><textarea id="${idPrefix}-headers" name="builderRequestHeaders" rows="4" spellcheck="false">${escapeHtml(stream.requestHeadersJson)}</textarea><small>Use a JSON object with string values.</small></div>
      <div class="form-field"><label for="${idPrefix}-body-kind">Request body</label><select id="${idPrefix}-body-kind" name="builderRequestBody" data-builder-request-body-kind><option value="none"${stream.requestBody === 'none' ? ' selected' : ''}>No body</option><option value="json"${stream.requestBody === 'json' ? ' selected' : ''}>JSON</option><option value="form"${stream.requestBody === 'form' ? ' selected' : ''}>Form fields</option></select></div>
      <div class="form-field" data-builder-conditional data-builder-request-body-field${stream.requestBody === 'none' ? ' hidden' : ''}><label for="${idPrefix}-body">${stream.requestBody === 'form' ? 'Form body fields (JSON)' : 'JSON request body'}</label><textarea id="${idPrefix}-body" name="builderRequestBodyJson" rows="5" spellcheck="false">${escapeHtml(stream.requestBodyJson)}</textarea></div>
    </div></details>
    <details class="builder-options" data-builder-options-section><summary>Pagination</summary><div class="builder-options-content">
      <div class="form-field"><label for="${idPrefix}-pagination">Pagination method</label><select id="${idPrefix}-pagination" name="builderPagination" data-builder-pagination><option value="none"${stream.pagination === 'none' ? ' selected' : ''}>No pagination</option><option value="OffsetIncrement"${stream.pagination === 'OffsetIncrement' ? ' selected' : ''}>Offset increment</option><option value="PageIncrement"${stream.pagination === 'PageIncrement' ? ' selected' : ''}>Page increment</option><option value="CursorPagination"${stream.pagination === 'CursorPagination' ? ' selected' : ''}>Cursor</option></select></div>
      <div class="builder-pagination-fields builder-options-content" data-builder-conditional data-builder-pagination-fields${stream.pagination === 'none' ? ' hidden' : ''}>
        <div class="form-row"><div class="form-field" data-builder-conditional data-builder-page-size-field><label for="${idPrefix}-page-size">Page size</label><input id="${idPrefix}-page-size" name="builderPageSize" type="number" min="1" step="1" value="${escapeHtml(stream.pageSize)}"${stream.pagination === 'PageIncrement' || stream.pagination === 'OffsetIncrement' ? ' required' : ''}></div><div class="form-field"><label for="${idPrefix}-page-size-injection">Inject page size into</label><select id="${idPrefix}-page-size-injection" name="builderPageSizeInjection" data-builder-page-size-injection>${pageInjection}</select></div></div>
        <div class="form-row" data-builder-conditional data-builder-page-size-targets${stream.pageSizeInjection === 'none' ? ' hidden' : ''}><div class="form-field"><label for="${idPrefix}-page-size-field">Page size field name</label><input id="${idPrefix}-page-size-field" name="builderPageSizeFieldName" value="${escapeHtml(stream.pageSizeFieldName)}"></div><div class="form-field" data-builder-conditional data-builder-page-size-field-path${stream.pageSizeInjection === 'body_json' ? '' : ' hidden'}><label for="${idPrefix}-page-size-path">Nested JSON field path</label><input id="${idPrefix}-page-size-path" name="builderPageSizeFieldPath" value="${escapeHtml(stream.pageSizeFieldPath)}" placeholder="pagination.limit"></div></div>
        <div class="form-row" data-builder-conditional data-builder-page-options${stream.pagination === 'PageIncrement' || stream.pagination === 'OffsetIncrement' ? '' : ' hidden'}><div class="form-field" data-builder-conditional data-builder-start-page${stream.pagination === 'PageIncrement' ? '' : ' hidden'}><label for="${idPrefix}-start-page">Start from page</label><input id="${idPrefix}-start-page" name="builderStartFromPage" type="number" min="0" step="1" value="${escapeHtml(stream.startFromPage)}"></div><label class="builder-checkbox-field"><input type="checkbox" name="builderInjectOnFirstRequest"${stream.injectOnFirstRequest ? ' checked' : ''}><span>Inject page or offset on the first request</span></label></div>
        <div class="form-field"><label for="${idPrefix}-page-token-injection">Inject page token into</label><select id="${idPrefix}-page-token-injection" name="builderPageTokenInjection" data-builder-page-token-injection>${tokenInjection}</select></div>
        <div class="form-row" data-builder-conditional data-builder-page-token-field${stream.pageTokenInjection === 'request_path' ? ' hidden' : ''}><div class="form-field"><label for="${idPrefix}-page-token-field">Page token field name</label><input id="${idPrefix}-page-token-field" name="builderPageTokenFieldName" value="${escapeHtml(stream.pageTokenFieldName)}"></div><div class="form-field" data-builder-conditional data-builder-page-token-field-path${stream.pageTokenInjection === 'body_json' ? '' : ' hidden'}><label for="${idPrefix}-page-token-path">Nested JSON field path</label><input id="${idPrefix}-page-token-path" name="builderPageTokenFieldPath" value="${escapeHtml(stream.pageTokenFieldPath)}" placeholder="pagination.cursor"></div></div>
        <div class="builder-cursor-options builder-options-content" data-builder-conditional data-builder-cursor-options${stream.pagination === 'CursorPagination' ? '' : ' hidden'}><div class="form-field"><label for="${idPrefix}-cursor-value">Next page cursor</label><input id="${idPrefix}-cursor-value" name="builderCursorValue" value="${escapeHtml(stream.cursorValue)}" placeholder="{{ response.next_cursor }}"><small>Expressions can read the response, headers, and last records.</small></div><div class="form-field"><label for="${idPrefix}-stop-condition">Stop condition (optional)</label><input id="${idPrefix}-stop-condition" name="builderStopCondition" value="${escapeHtml(stream.stopCondition)}" placeholder="{{ response.has_more is false }}"><small>Stop when this expression evaluates to true.</small></div></div>
      </div>
    </div></details>
    ${streamCount > 1 ? '<button class="button button-quiet button-small" type="button" data-action="builder-remove-stream">Remove stream</button>' : ''}</fieldset>`;
}

function updateDeclarativeBuilderAuthFields(form: HTMLFormElement): void {
  const auth = form.querySelector<HTMLSelectElement>('[data-builder-auth]')?.value;
  for (const field of form.querySelectorAll<HTMLElement>('[data-builder-auth-fields]')) {
    field.hidden = field.dataset.builderAuthFields === 'token'
      ? auth !== 'bearer' && auth !== 'api_key'
      : auth !== 'basic';
    for (const input of field.querySelectorAll<HTMLInputElement>('input')) {
      input.required = !field.hidden;
    }
  }
  const apiKeyField = form.querySelector<HTMLElement>('[data-builder-api-key-field]');
  if (apiKeyField) {
    apiKeyField.hidden = auth !== 'api_key';
    const input = apiKeyField.querySelector<HTMLInputElement>('input');
    if (input) {
      input.required = auth === 'api_key';
    }
  }
  updateDeclarativeBuilderControlState(form);
}

function updateDeclarativeBuilderControlState(form: HTMLFormElement): void {
  const visualPanel = form.querySelector<HTMLElement>('[data-builder-visual-panel]');
  const yamlPanel = form.querySelector<HTMLElement>('[data-builder-yaml-panel]');
  const visualActive = form.dataset.builderMode === 'visual';
  if (visualPanel) {
    visualPanel.hidden = !visualActive;
    for (const row of visualPanel.querySelectorAll<HTMLElement>('[data-builder-stream-row]')) {
      updateDeclarativeBuilderStreamFields(row);
    }
    for (const control of visualPanel.querySelectorAll<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement | HTMLButtonElement>(
      'input, select, textarea, button',
    )) {
      const authFieldHidden = control.closest<HTMLElement>('[data-builder-auth-fields]')?.hidden === true
        || control.closest<HTMLElement>('[data-builder-api-key-field]')?.hidden === true;
      const conditionalFieldHidden = control.closest<HTMLElement>('[data-builder-conditional][hidden]') !== null;
      const optionsSection = control.closest<HTMLDetailsElement>('[data-builder-options-section]');
      const optionsSectionClosed = optionsSection !== null && !optionsSection.open;
      control.disabled = !visualActive || authFieldHidden || conditionalFieldHidden || optionsSectionClosed;
    }
  }
  if (yamlPanel) {
    const yamlActive = !visualActive;
    yamlPanel.hidden = !yamlActive;
    for (const control of yamlPanel.querySelectorAll<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement | HTMLButtonElement>(
      'input, select, textarea, button',
    )) control.disabled = !yamlActive;
  }
}

function updateDeclarativeBuilderStreamFields(row: HTMLElement): void {
  const requestBody = row.querySelector<HTMLSelectElement>('[data-builder-request-body-kind]')?.value;
  const bodyField = row.querySelector<HTMLElement>('[data-builder-request-body-field]');
  if (bodyField) {
    bodyField.hidden = requestBody === 'none';
    const label = bodyField.querySelector('label');
    if (label) label.textContent = requestBody === 'form' ? 'Form body fields (JSON)' : 'JSON request body';
  }

  const pagination = row.querySelector<HTMLSelectElement>('[data-builder-pagination]')?.value;
  const previousPagination = row.dataset.builderPaginationCurrent;
  if (pagination && previousPagination && pagination !== previousPagination) {
    const defaultTokenFields: Record<string, string> = {
      none: 'offset',
      PageIncrement: 'page',
      OffsetIncrement: 'offset',
      CursorPagination: 'next_page_token',
    };
    const tokenField = row.querySelector<HTMLInputElement>('[name="builderPageTokenFieldName"]');
    if (tokenField && (tokenField.value.trim() === defaultTokenFields[previousPagination]
      || tokenField.value.trim().length === 0)) {
      tokenField.value = defaultTokenFields[pagination] ?? tokenField.value;
    }
    row.dataset.builderPaginationCurrent = pagination;
  }
  const paginationFields = row.querySelector<HTMLElement>('[data-builder-pagination-fields]');
  if (paginationFields) paginationFields.hidden = pagination === 'none';
  const pageMode = pagination === 'PageIncrement' || pagination === 'OffsetIncrement';
  const pageOptions = row.querySelector<HTMLElement>('[data-builder-page-options]');
  if (pageOptions) pageOptions.hidden = !pageMode;
  const startPage = row.querySelector<HTMLElement>('[data-builder-start-page]');
  if (startPage) startPage.hidden = pagination !== 'PageIncrement';
  const pageSize = row.querySelector<HTMLInputElement>('[name="builderPageSize"]');
  if (pageSize) pageSize.required = pageMode;
  const pageSizeInjection = row.querySelector<HTMLSelectElement>('[data-builder-page-size-injection]')?.value;
  const pageSizeTargets = row.querySelector<HTMLElement>('[data-builder-page-size-targets]');
  if (pageSizeTargets) pageSizeTargets.hidden = pageSizeInjection === 'none';
  const pageSizePath = row.querySelector<HTMLElement>('[data-builder-page-size-field-path]');
  if (pageSizePath) pageSizePath.hidden = pageSizeInjection !== 'body_json';
  const pageTokenInjection = row.querySelector<HTMLSelectElement>('[data-builder-page-token-injection]');
  if (pageTokenInjection) {
    const requestPathOption = pageTokenInjection.querySelector<HTMLOptionElement>('option[value="request_path"]');
    if (requestPathOption) requestPathOption.disabled = pagination !== 'CursorPagination';
    if (pagination !== 'CursorPagination' && pageTokenInjection.value === 'request_path') {
      pageTokenInjection.value = 'request_parameter';
    }
  }
  const tokenInjection = pageTokenInjection?.value;
  const pageTokenField = row.querySelector<HTMLElement>('[data-builder-page-token-field]');
  if (pageTokenField) pageTokenField.hidden = tokenInjection === 'request_path';
  const pageTokenPath = row.querySelector<HTMLElement>('[data-builder-page-token-field-path]');
  if (pageTokenPath) pageTokenPath.hidden = tokenInjection !== 'body_json';
  const pageSizeFieldName = row.querySelector<HTMLInputElement>('[name="builderPageSizeFieldName"]');
  const pageSizeFieldPathInput = row.querySelector<HTMLInputElement>('[name="builderPageSizeFieldPath"]');
  if (pageSizeFieldName) pageSizeFieldName.required = pageSizeInjection !== 'none'
    && (pageSizeInjection !== 'body_json' || pageSizeFieldPathInput?.value.trim().length === 0);
  if (pageSizeFieldPathInput) pageSizeFieldPathInput.required = pageSizeInjection === 'body_json'
    && pageSizeFieldName?.value.trim().length === 0;
  const pageTokenFieldName = row.querySelector<HTMLInputElement>('[name="builderPageTokenFieldName"]');
  const pageTokenFieldPathInput = row.querySelector<HTMLInputElement>('[name="builderPageTokenFieldPath"]');
  if (pageTokenFieldName) pageTokenFieldName.required = tokenInjection !== 'request_path'
    && (tokenInjection !== 'body_json' || pageTokenFieldPathInput?.value.trim().length === 0);
  if (pageTokenFieldPathInput) pageTokenFieldPathInput.required = tokenInjection === 'body_json'
    && pageTokenFieldName?.value.trim().length === 0;
  const cursorFields = row.querySelector<HTMLElement>('[data-builder-cursor-options]');
  if (cursorFields) cursorFields.hidden = pagination !== 'CursorPagination';
  const cursorValue = row.querySelector<HTMLInputElement>('[name="builderCursorValue"]');
  if (cursorValue) cursorValue.required = pagination === 'CursorPagination';
}

function parseBuilderJsonObject(value: string, label: string): JsonObject {
  let parsed: unknown;
  try {
    parsed = parseEditableJson(value);
  } catch (error) {
    throw new Error(`${label} is invalid JSON: ${errorMessage(error)}`);
  }
  if (!isObject(parsed)) throw new Error(`${label} must be a JSON object.`);
  return parsed as JsonObject;
}

function validateBuilderRequestValues(value: JsonObject, label: string, stringOnly = false): void {
  for (const [key, entry] of Object.entries(value)) {
    const scalar = typeof entry === 'string' || typeof entry === 'number' || typeof entry === 'boolean';
    const scalarList = Array.isArray(entry) && entry.every((item) => (
      typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean'
    ));
    if (stringOnly ? typeof entry !== 'string' : !scalar && !scalarList) {
      throw new Error(`${label}.${key} must be ${stringOnly ? 'a string' : 'a scalar or an array of scalars'}.`);
    }
  }
}

function builderPaginationRequestOption(
  injection: string,
  fieldName: string,
  fieldPath: string,
  allowRequestPath: boolean,
  label: string,
): JsonObject | undefined {
  if (injection === 'none') return undefined;
  if (injection === 'request_path') {
    if (!allowRequestPath) throw new Error(`${label} cannot replace the request path for this pagination mode.`);
    return { type: 'RequestPath' };
  }
  if (!['request_parameter', 'header', 'body_data', 'body_json'].includes(injection)) {
    throw new Error(`Choose a supported ${label.toLowerCase()} injection target.`);
  }
  const path = fieldPath.trim();
  const pathParts = path.length === 0 ? [] : path.split('.');
  if (pathParts.some((part) => part.length === 0 || part !== part.trim())) {
    throw new Error(`${label} JSON field path must use non-empty dot-separated names.`);
  }
  if (pathParts.length > 0 && injection !== 'body_json') {
    throw new Error(`${label} nested paths are available for JSON body injection.`);
  }
  const name = fieldName.trim();
  if (pathParts.length === 0 && name.length === 0) throw new Error(`Enter a field name for ${label.toLowerCase()}.`);
  return {
    type: 'RequestOption',
    inject_into: injection,
    ...(pathParts.length > 0 ? { field_path: pathParts } : { field_name: name }),
  };
}

function builderManifestFromForm(form: HTMLFormElement): JsonObject {
  const value = (name: string): string => form.querySelector<HTMLInputElement | HTMLSelectElement>(`[name="${name}"]`)?.value.trim() ?? '';
  const baseUrl = value('builderBaseUrl');
  let parsedBaseUrl: URL;
  try {
    parsedBaseUrl = new URL(baseUrl);
  } catch {
    throw new Error('Enter a valid API base URL.');
  }
  if (parsedBaseUrl.protocol !== 'http:' && parsedBaseUrl.protocol !== 'https:') {
    throw new Error('The API base URL must use HTTP or HTTPS.');
  }
  const auth = value('builderAuth') as DeclarativeBuilderAuth;
  if (!['none', 'bearer', 'api_key', 'basic'].includes(auth)) throw new Error('Choose a supported authentication method.');
  const streamRows = [...form.querySelectorAll<HTMLElement>('[data-builder-stream-row]')];
  if (streamRows.length === 0) throw new Error('Add at least one stream.');
  const configurationProperties: JsonObject = {};
  const required: string[] = [];
  const authenticator: JsonObject | undefined = auth === 'bearer'
    ? { type: 'BearerAuthenticator', api_token: `{{ config['${value('builderCredentialField')}'] }}` }
    : auth === 'api_key'
      ? {
        type: 'ApiKeyAuthenticator',
        api_token: `{{ config['${value('builderCredentialField')}'] }}`,
        inject_into: { type: 'RequestOption', inject_into: 'header', field_name: value('builderRequestField') },
      }
      : auth === 'basic'
        ? {
          type: 'BasicHttpAuthenticator',
          username: `{{ config['${value('builderUsernameField')}'] }}`,
          password: `{{ config['${value('builderPasswordField')}'] }}`,
        }
        : undefined;
  if (auth === 'bearer' || auth === 'api_key') {
    const field = value('builderCredentialField');
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(field)) throw new Error('Use a simple name for the credential field.');
    setOwnJsonProperty(configurationProperties, field, { type: 'string', airbyte_secret: true });
    required.push(field);
    if (auth === 'api_key') {
      const header = value('builderRequestField');
      try {
        new Headers({ [header]: 'value' });
      } catch {
        throw new Error('Enter a valid API key header name.');
      }
    }
  } else if (auth === 'basic') {
    const usernameField = value('builderUsernameField');
    const passwordField = value('builderPasswordField');
    if (![usernameField, passwordField].every((field) => /^[A-Za-z_][A-Za-z0-9_]*$/u.test(field))) {
      throw new Error('Use simple names for the username and password fields.');
    }
    if (usernameField === passwordField) throw new Error('Username and password fields need different names.');
    setOwnJsonProperty(configurationProperties, usernameField, { type: 'string' });
    setOwnJsonProperty(configurationProperties, passwordField, { type: 'string', airbyte_secret: true });
    required.push(usernameField, passwordField);
  }
  const streamNames = new Set<string>();
  const streams = streamRows.map((row) => {
    const streamValue = (name: string): string => row.querySelector<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>(`[name="${name}"]`)?.value.trim() ?? '';
    const streamName = streamValue('builderStreamName');
    if (!streamName) throw new Error('Give each stream a name.');
    if (streamNames.has(streamName)) throw new Error(`Stream name ${streamName} is used more than once.`);
    streamNames.add(streamName);
    const path = streamValue('builderStreamPath');
    if (!path) throw new Error(`Enter an endpoint path for ${streamName}.`);
    const httpMethod = streamValue('builderStreamMethod') || 'GET';
    if (!['GET', 'POST', 'PUT', 'DELETE'].includes(httpMethod)) {
      throw new Error(`Choose a supported HTTP method for ${streamName}.`);
    }
    let schema: unknown;
    try {
      schema = parseEditableJson(streamValue('builderSchemaJson'));
    } catch (error) {
      throw new Error(`Schema for ${streamName} is invalid JSON: ${errorMessage(error)}`);
    }
    if (!isObject(schema)) throw new Error(`Schema for ${streamName} must be a JSON object.`);
    const fieldPath = streamValue('builderRecordPath').replace(/^\$\.?/u, '').split(/[./]/u).filter(Boolean);
    const requestParameters = parseBuilderJsonObject(streamValue('builderRequestParameters'), `Query parameters for ${streamName}`);
    validateBuilderRequestValues(requestParameters, `Query parameters for ${streamName}`);
    const requestHeaders = parseBuilderJsonObject(streamValue('builderRequestHeaders'), `Request headers for ${streamName}`);
    validateBuilderRequestValues(requestHeaders, `Request headers for ${streamName}`, true);
    const requestBodyType = streamValue('builderRequestBody') as DeclarativeBuilderRequestBody;
    if (!['none', 'json', 'form'].includes(requestBodyType)) throw new Error(`Choose a supported request body format for ${streamName}.`);
    const requestBody = requestBodyType === 'none'
      ? undefined
      : parseBuilderJsonObject(streamValue('builderRequestBodyJson'), `Request body for ${streamName}`);
    if (requestBodyType !== 'none' && httpMethod === 'GET') {
      throw new Error(`Choose POST, PUT, or DELETE for ${streamName} to send a request body.`);
    }
    if (requestBodyType === 'form' && requestBody !== undefined) {
      validateBuilderRequestValues(requestBody, `Form body for ${streamName}`);
    }
    const paginationType = streamValue('builderPagination') as DeclarativeBuilderPagination;
    if (!['none', 'PageIncrement', 'OffsetIncrement', 'CursorPagination'].includes(paginationType)) {
      throw new Error(`Choose a supported pagination mode for ${streamName}.`);
    }
    let paginator: JsonObject | undefined;
    if (paginationType !== 'none') {
      const rawPageSize = streamValue('builderPageSize');
      const pageSize = rawPageSize.length === 0 ? undefined : Number(rawPageSize);
      if (pageSize !== undefined && (!Number.isSafeInteger(pageSize) || pageSize < 1)) {
        throw new Error(`Page size for ${streamName} must be a positive whole number.`);
      }
      if ((paginationType === 'PageIncrement' || paginationType === 'OffsetIncrement') && pageSize === undefined) {
        throw new Error(`Enter a page size for ${streamName}.`);
      }
      const pageSizeOption = builderPaginationRequestOption(
        streamValue('builderPageSizeInjection'),
        streamValue('builderPageSizeFieldName'),
        streamValue('builderPageSizeFieldPath'),
        false,
        'Page size',
      );
      if (pageSizeOption !== undefined && pageSize === undefined) {
        throw new Error(`Enter a page size for ${streamName} before configuring its request field.`);
      }
      const pageTokenOption = builderPaginationRequestOption(
        streamValue('builderPageTokenInjection'),
        streamValue('builderPageTokenFieldName'),
        streamValue('builderPageTokenFieldPath'),
        paginationType === 'CursorPagination',
        'Page token',
      );
      if (pageTokenOption === undefined) throw new Error(`Choose where ${streamName} receives its next page token.`);
      const strategy: JsonObject = { type: paginationType };
      if (pageSize !== undefined) strategy.page_size = pageSize;
      if (paginationType === 'PageIncrement') {
        const startFromPage = Number(streamValue('builderStartFromPage') || '0');
        if (!Number.isSafeInteger(startFromPage) || startFromPage < 0) {
          throw new Error(`Start page for ${streamName} must be a non-negative whole number.`);
        }
        strategy.start_from_page = startFromPage;
        strategy.inject_on_first_request = row.querySelector<HTMLInputElement>('[name="builderInjectOnFirstRequest"]')?.checked ?? false;
      } else if (paginationType === 'OffsetIncrement') {
        strategy.inject_on_first_request = row.querySelector<HTMLInputElement>('[name="builderInjectOnFirstRequest"]')?.checked ?? false;
      } else {
        const cursorValue = streamValue('builderCursorValue');
        if (cursorValue.length === 0) throw new Error(`Enter the next page cursor expression for ${streamName}.`);
        strategy.cursor_value = cursorValue;
        const stopCondition = streamValue('builderStopCondition');
        if (stopCondition.length > 0) strategy.stop_condition = stopCondition;
      }
      paginator = {
        type: 'DefaultPaginator',
        pagination_strategy: strategy,
        ...(pageSizeOption === undefined ? {} : { page_size_option: pageSizeOption }),
        page_token_option: pageTokenOption,
      };
    }
    const requester: JsonObject = {
      type: 'HttpRequester',
      url_base: baseUrl,
      path,
      http_method: httpMethod,
      ...(authenticator === undefined ? {} : { authenticator }),
      ...(Object.keys(requestParameters).length === 0 ? {} : { request_parameters: requestParameters }),
      ...(Object.keys(requestHeaders).length === 0 ? {} : { request_headers: requestHeaders }),
      ...(requestBodyType === 'json' && requestBody !== undefined ? { request_body_json: requestBody } : {}),
      ...(requestBodyType === 'form' && requestBody !== undefined ? { request_body_data: requestBody } : {}),
    };
    return {
      type: 'DeclarativeStream',
      name: streamName,
      schema_loader: { type: 'InlineSchemaLoader', schema },
      retriever: {
        type: 'SimpleRetriever',
        requester,
        ...(paginator === undefined ? {} : { paginator }),
        record_selector: {
          type: 'RecordSelector',
          extractor: { type: 'DpathExtractor', field_path: fieldPath },
        },
      },
    } as JsonObject;
  });
  const firstStreamName = String(streams[0]?.name ?? '');
  const manifest: JsonObject = {
    version: value('builderManifestVersion') || '1.0.0',
    type: 'DeclarativeSource',
    check: { type: 'CheckStream', stream_names: [firstStreamName] },
    streams,
    spec: {
      type: 'Spec',
      connection_specification: { type: 'object', required, properties: configurationProperties },
    },
  };
  return manifest;
}

function onlyBuilderKeys(value: Record<string, unknown>, allowed: string[]): boolean {
  return Object.keys(value).every((key) => allowed.includes(key));
}

function builderConfigField(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  return /^\{\{\s*config\[['"]([A-Za-z_][A-Za-z0-9_]*)['"]\]\s*\}\}$/u.exec(value)?.[1];
}

function builderRequestValuesText(value: unknown, stringOnly = false, validateValues = true): string | undefined {
  if (value === undefined) return '{}';
  if (!isObject(value)) return undefined;
  if (validateValues) {
    try {
      validateBuilderRequestValues(value as JsonObject, 'Request values', stringOnly);
    } catch {
      return undefined;
    }
  }
  return JSON.stringify(value, null, 2);
}

function builderPaginationOptionState(
  value: unknown,
  allowRequestPath: boolean,
): DeclarativeBuilderPaginationOptionState | null | undefined {
  if (value === undefined || value === null) return null;
  if (!isObject(value)) return undefined;
  const type = value.type === undefined ? 'RequestOption' : value.type;
  if (type === 'RequestPath') {
    return allowRequestPath && onlyBuilderKeys(value, ['type'])
      ? { injection: 'request_path', fieldName: '', fieldPath: '' }
      : undefined;
  }
  if (type !== 'RequestOption' || !onlyBuilderKeys(value, ['type', 'field_name', 'field_path', 'inject_into'])) return undefined;
  const injection = value.inject_into;
  if (typeof injection !== 'string'
    || !['request_parameter', 'header', 'body_data', 'body_json'].includes(injection)) return undefined;
  const fieldName = value.field_name === undefined ? undefined : value.field_name;
  const rawFieldPath = value.field_path === undefined ? undefined : value.field_path;
  if (fieldName !== undefined && (typeof fieldName !== 'string' || fieldName.trim().length === 0)) return undefined;
  if (rawFieldPath !== undefined && (!Array.isArray(rawFieldPath)
    || !rawFieldPath.every((part) => typeof part === 'string' && part.length > 0
      && part === part.trim() && !part.includes('.') && !part.includes('/')))) return undefined;
  if ((fieldName === undefined) === (rawFieldPath === undefined)) return undefined;
  if (rawFieldPath !== undefined && injection !== 'body_json') return undefined;
  return {
    injection: injection as DeclarativeBuilderInjection,
    fieldName: typeof fieldName === 'string' ? fieldName : '',
    fieldPath: Array.isArray(rawFieldPath) ? (rawFieldPath as string[]).join('.') : '',
  };
}

function declarativeBuilderPaginationState(
  value: unknown,
): Pick<DeclarativeBuilderStream, 'pagination' | 'pageSize' | 'pageSizeInjection' | 'pageSizeFieldName'
  | 'pageSizeFieldPath' | 'pageTokenInjection' | 'pageTokenFieldName' | 'pageTokenFieldPath'
  | 'startFromPage' | 'injectOnFirstRequest' | 'cursorValue' | 'stopCondition'> | undefined {
  const defaults = {
    pagination: 'none' as const,
    pageSize: '100',
    pageSizeInjection: 'request_parameter' as const,
    pageSizeFieldName: 'limit',
    pageSizeFieldPath: '',
    pageTokenInjection: 'request_parameter' as const,
    pageTokenFieldName: 'offset',
    pageTokenFieldPath: '',
    startFromPage: '0',
    injectOnFirstRequest: false,
    cursorValue: '',
    stopCondition: '',
  };
  if (value === undefined || value === null) return defaults;
  if (!isObject(value)) return undefined;
  if (value.type === 'NoPagination') return onlyBuilderKeys(value, ['type']) ? defaults : undefined;
  if (value.type !== 'DefaultPaginator'
    || !onlyBuilderKeys(value, ['type', 'page_size', 'page_size_option', 'page_token_option', 'pagination_strategy'])
    || !isObject(value.pagination_strategy)) return undefined;
  const strategy = value.pagination_strategy;
  const type = strategy.type;
  if (type !== 'PageIncrement' && type !== 'OffsetIncrement' && type !== 'CursorPagination') return undefined;
  const strategyKeys = type === 'PageIncrement'
    ? ['type', 'page_size', 'start_from_page', 'inject_on_first_request']
    : type === 'OffsetIncrement'
      ? ['type', 'page_size', 'inject_on_first_request']
      : ['type', 'page_size', 'cursor_value', 'stop_condition'];
  if (!onlyBuilderKeys(strategy, strategyKeys)) return undefined;
  if (Object.hasOwn(strategy, 'page_size') && Object.hasOwn(value, 'page_size')) return undefined;
  const pageSizeValue = strategy.page_size ?? value.page_size;
  if (pageSizeValue !== undefined && (typeof pageSizeValue !== 'number'
    || !Number.isSafeInteger(pageSizeValue) || pageSizeValue < 1)) return undefined;
  if (type !== 'CursorPagination' && pageSizeValue === undefined) return undefined;
  const pageSizeOption = builderPaginationOptionState(value.page_size_option, false);
  if (pageSizeOption === undefined || pageSizeOption !== null && pageSizeValue === undefined) return undefined;
  const pageTokenOption = builderPaginationOptionState(value.page_token_option, type === 'CursorPagination');
  if (pageTokenOption === null || pageTokenOption === undefined) return undefined;
  let startFromPage = 0;
  let injectOnFirstRequest = false;
  let cursorValue = '';
  let stopCondition = '';
  if (type === 'PageIncrement') {
    const start = strategy.start_from_page ?? 0;
    if (typeof start !== 'number' || !Number.isSafeInteger(start) || start < 0) return undefined;
    if (strategy.inject_on_first_request !== undefined && typeof strategy.inject_on_first_request !== 'boolean') return undefined;
    startFromPage = start;
    injectOnFirstRequest = strategy.inject_on_first_request === true;
  } else if (type === 'OffsetIncrement') {
    if (strategy.inject_on_first_request !== undefined && typeof strategy.inject_on_first_request !== 'boolean') return undefined;
    injectOnFirstRequest = strategy.inject_on_first_request === true;
  } else {
    if (typeof strategy.cursor_value !== 'string' || strategy.cursor_value.length === 0) return undefined;
    if (strategy.stop_condition !== undefined && typeof strategy.stop_condition !== 'string') return undefined;
    cursorValue = strategy.cursor_value;
    stopCondition = typeof strategy.stop_condition === 'string' ? strategy.stop_condition : '';
  }
  return {
    pagination: type,
    pageSize: pageSizeValue === undefined ? '' : String(pageSizeValue),
    pageSizeInjection: pageSizeOption?.injection ?? 'none',
    pageSizeFieldName: pageSizeOption?.fieldName ?? '',
    pageSizeFieldPath: pageSizeOption?.fieldPath ?? '',
    pageTokenInjection: pageTokenOption.injection,
    pageTokenFieldName: pageTokenOption.fieldName,
    pageTokenFieldPath: pageTokenOption.fieldPath,
    startFromPage: String(startFromPage),
    injectOnFirstRequest,
    cursorValue,
    stopCondition,
  };
}

function declarativeBuilderStateFromManifest(manifest: JsonObject): DeclarativeBuilderState | undefined {
  if (manifest.type !== 'DeclarativeSource' || !Array.isArray(manifest.streams)
    || !onlyBuilderKeys(manifest, ['version', 'type', 'check', 'streams', 'spec'])) return undefined;
  if (typeof manifest.version !== 'string' || manifest.version.length === 0 || manifest.version !== manifest.version.trim()) return undefined;
  if (!isObject(manifest.check) || manifest.check.type !== 'CheckStream'
    || !onlyBuilderKeys(manifest.check, ['type', 'stream_names'])
    || !Array.isArray(manifest.check.stream_names) || manifest.check.stream_names.length !== 1) return undefined;
  const spec = manifest.spec;
  if (!isObject(spec) || spec.type !== 'Spec' || !onlyBuilderKeys(spec, ['type', 'connection_specification'])) return undefined;
  const connectionSpec = spec.connection_specification;
  if (!isObject(connectionSpec) || connectionSpec.type !== 'object'
    || !onlyBuilderKeys(connectionSpec, ['type', 'required', 'properties'])
    || !Array.isArray(connectionSpec.required) || !isObject(connectionSpec.properties)) return undefined;
  const streamStates: DeclarativeBuilderStream[] = [];
  const streamNames = new Set<string>();
  let baseUrl: string | undefined;
  let authType: DeclarativeBuilderAuth | undefined;
  let credentialField = 'api_token';
  let requestField = 'X-API-Key';
  let usernameField = 'username';
  let passwordField = 'password';
  let normalizedAuthenticator: string | undefined;
  for (const entry of manifest.streams) {
    if (!isObject(entry) || entry.type !== 'DeclarativeStream'
      || !onlyBuilderKeys(entry, ['type', 'name', 'schema_loader', 'retriever'])
      || typeof entry.name !== 'string' || entry.name.trim().length === 0
      || entry.name !== entry.name.trim() || streamNames.has(entry.name)
      || !isObject(entry.schema_loader)
      || entry.schema_loader.type !== 'InlineSchemaLoader'
      || !onlyBuilderKeys(entry.schema_loader, ['type', 'schema']) || !isObject(entry.schema_loader.schema)
      || !isObject(entry.retriever) || entry.retriever.type !== 'SimpleRetriever'
      || !onlyBuilderKeys(entry.retriever, ['type', 'requester', 'record_selector', 'paginator'])
      || !isObject(entry.retriever.requester)) return undefined;
    const retriever = entry.retriever;
    const requester = entry.retriever.requester;
    const httpMethod = typeof requester.http_method === 'string' ? requester.http_method.toUpperCase() : 'GET';
    if (requester.type !== 'HttpRequester'
      || !onlyBuilderKeys(requester, [
        'type', 'url_base', 'path', 'http_method', 'authenticator',
        'request_parameters', 'request_headers', 'request_body_json', 'request_body_data',
      ])
      || typeof requester.url_base !== 'string' || typeof requester.path !== 'string'
      || requester.path.trim().length === 0 || requester.path !== requester.path.trim()
      || (requester.http_method !== undefined && typeof requester.http_method !== 'string')
      || !['GET', 'POST', 'PUT', 'DELETE'].includes(httpMethod)) return undefined;
    if (requester.request_body_json !== undefined && requester.request_body_data !== undefined) return undefined;
    const requestParametersJson = builderRequestValuesText(requester.request_parameters);
    const requestHeadersJson = builderRequestValuesText(requester.request_headers, true);
    const requestBodyJson = builderRequestValuesText(requester.request_body_json, false, false);
    const requestBodyDataJson = builderRequestValuesText(requester.request_body_data);
    const paginationState = declarativeBuilderPaginationState(retriever.paginator);
    if (requestParametersJson === undefined || requestHeadersJson === undefined
      || requestBodyJson === undefined || requestBodyDataJson === undefined || paginationState === undefined) return undefined;
    if (baseUrl === undefined) baseUrl = requester.url_base;
    else if (baseUrl !== requester.url_base) return undefined;
    try {
      const parsedBaseUrl = new URL(requester.url_base);
      if (parsedBaseUrl.protocol !== 'http:' && parsedBaseUrl.protocol !== 'https:') return undefined;
    } catch {
      return undefined;
    }
    if (!isObject(retriever.record_selector)
      || retriever.record_selector.type !== 'RecordSelector'
      || !onlyBuilderKeys(retriever.record_selector, ['type', 'extractor'])
      || !isObject(retriever.record_selector.extractor)
      || retriever.record_selector.extractor.type !== 'DpathExtractor'
      || !onlyBuilderKeys(retriever.record_selector.extractor, ['type', 'field_path'])
      || !Array.isArray(retriever.record_selector.extractor.field_path)
      || !retriever.record_selector.extractor.field_path.every((part, index) => (
        typeof part === 'string' && part.length > 0 && part === part.trim()
        && !part.includes('.') && !part.includes('/') && (index !== 0 || !part.startsWith('$'))
      ))) return undefined;
    let nextAuth: DeclarativeBuilderAuth = 'none';
    const authenticator = requester.authenticator;
    if (authenticator !== undefined && authenticator !== null) {
      if (!isObject(authenticator)) return undefined;
      if (authenticator.type === 'BearerAuthenticator' && onlyBuilderKeys(authenticator, ['type', 'api_token'])) {
        nextAuth = 'bearer';
        const field = builderConfigField(authenticator.api_token);
        if (!field) return undefined;
        credentialField = field;
      } else if (authenticator.type === 'ApiKeyAuthenticator'
        && onlyBuilderKeys(authenticator, ['type', 'api_token', 'inject_into'])
        && isObject(authenticator.inject_into)
        && authenticator.inject_into.type === 'RequestOption'
        && authenticator.inject_into.inject_into === 'header'
        && typeof authenticator.inject_into.field_name === 'string'
        && onlyBuilderKeys(authenticator.inject_into, ['type', 'inject_into', 'field_name'])) {
        nextAuth = 'api_key';
        const field = builderConfigField(authenticator.api_token);
        if (!field) return undefined;
        credentialField = field;
        requestField = authenticator.inject_into.field_name;
      } else if (authenticator.type === 'BasicHttpAuthenticator'
        && onlyBuilderKeys(authenticator, ['type', 'username', 'password'])) {
        nextAuth = 'basic';
        const username = builderConfigField(authenticator.username);
        const password = builderConfigField(authenticator.password);
        if (!username || !password || username === password) return undefined;
        usernameField = username;
        passwordField = password;
      } else if (authenticator.type !== 'NoAuth' || !onlyBuilderKeys(authenticator, ['type'])) return undefined;
    }
    const authSignature = JSON.stringify(authenticator ?? null);
    if (normalizedAuthenticator !== undefined && normalizedAuthenticator !== authSignature) return undefined;
    normalizedAuthenticator = authSignature;
    if (authType !== undefined && authType !== nextAuth) return undefined;
    authType = nextAuth;
    streamStates.push({
      name: entry.name,
      path: requester.path,
      httpMethod,
      recordPath: (retriever.record_selector.extractor.field_path as string[]).join('.'),
      schemaJson: JSON.stringify(entry.schema_loader.schema, null, 2),
      requestParametersJson,
      requestHeadersJson,
      requestBody: requester.request_body_json !== undefined ? 'json' : requester.request_body_data !== undefined ? 'form' : 'none',
      requestBodyJson: requester.request_body_json !== undefined ? requestBodyJson : requestBodyDataJson,
      ...paginationState,
    });
    streamNames.add(entry.name);
  }
  if (streamStates.length === 0 || manifest.check.stream_names[0] !== streamStates[0]?.name) return undefined;
  const specProperties = connectionSpec.properties;
  const actualFields = Object.keys(specProperties).sort();
  const expectedFields = authType === 'bearer' || authType === 'api_key'
    ? [credentialField]
    : authType === 'basic' ? [usernameField, passwordField].sort() : [];
  if (JSON.stringify(actualFields) !== JSON.stringify(expectedFields)) return undefined;
  for (const field of expectedFields) {
    const property = specProperties[field];
    if (!isObject(property) || !onlyBuilderKeys(property, ['type', 'airbyte_secret']) || property.type !== 'string') return undefined;
    const secret = authType === 'basic'
      ? field === passwordField
      : authType === 'bearer' || authType === 'api_key'
        ? field === credentialField
        : false;
    if ((property.airbyte_secret === true) !== secret) return undefined;
  }
  const required = [...connectionSpec.required];
  if (!required.every((field) => typeof field === 'string')
    || JSON.stringify([...required].sort()) !== JSON.stringify([...expectedFields].sort())) return undefined;
  return {
    baseUrl: baseUrl ?? '',
    version: manifest.version,
    auth: authType ?? 'none',
    credentialField,
    requestField,
    usernameField,
    passwordField,
    streams: streamStates,
  };
}

async function openDeclarativeDefinitionEditor(definitionId?: string): Promise<void> {
  let definition: DeclarativeSourceDefinition | undefined;
  try {
    if (definitionId !== undefined) {
      showModal('Edit declarative source', 'Update the manifest used by this source definition.', '<div class="loading-state"><span class="spinner" aria-label="Loading definition"></span></div>');
      definition = await api<DeclarativeSourceDefinition>(declarativeSourceDefinitionsPath(definitionId));
    }
    const manifest = definition?.manifest ?? starterDeclarativeManifest();
    const builder = declarativeBuilderStateFromManifest(manifest);
    let yaml = JSON.stringify(manifest, null, 2);
    try {
      const formatted = await api<{ yaml: string }>(declarativeSourceBuilderActionPath('format'), {
        method: 'POST',
        body: JSON.stringify({ manifest }),
      });
      yaml = formatted.yaml;
    } catch {
      // JSON is also valid YAML and keeps an advanced manifest available for editing.
    }
    const mode = builder ? 'visual' : 'yaml';
    modal.innerHTML = modalFrame(
      definition ? 'Edit declarative source' : 'New declarative source',
      definition ? `${definition.name} · version ${definition.version}` : 'Define the API requests and records for a reusable source.',
      `<form data-form="declarative-definition" data-mode="${definition ? 'edit' : 'create'}" data-builder-mode="${mode}"${definition ? ` data-id="${escapeHtml(definition.id)}"` : ''} class="modal-body">
        <div class="form-field"><label for="definition-name">Name</label><input id="definition-name" name="name" required maxlength="150"${definition ? ` value="${escapeHtml(definition.name)}" readonly` : ' placeholder="Customer API"'}></div>
        <div class="builder-mode-tabs" role="group" aria-label="Manifest editor"><button class="button button-small${mode === 'visual' ? '' : ' button-quiet'}" type="button" aria-pressed="${mode === 'visual'}" data-action="builder-visual-mode">Visual builder</button><button class="button button-small${mode === 'yaml' ? '' : ' button-quiet'}" type="button" aria-pressed="${mode === 'yaml'}" data-action="builder-yaml-mode">YAML</button></div>
        <div data-builder-visual-panel${mode === 'visual' ? '' : ' hidden'}><div data-builder-visual-fields>${renderDeclarativeBuilderFields(builder ?? starterDeclarativeBuilderState())}</div><p class="definition-help">Visual mode covers common HTTP API sources. YAML mode supports every declarative component in the runtime.</p></div>
        <div data-builder-yaml-panel${mode === 'yaml' ? '' : ' hidden'}><div class="form-field"><label for="definition-manifest">YAML manifest</label><textarea id="definition-manifest" name="manifestYaml" rows="22" spellcheck="false">${escapeHtml(yaml)}</textarea><small>Import or edit the complete declarative source manifest.</small></div></div>
        <p class="form-error hidden" data-form-error></p>
        <div class="modal-footer"><button class="button button-secondary" type="button" data-action="manage-declarative-sources">Back to definitions</button><button class="button" type="submit">${definition ? 'Save manifest' : 'Create definition'}</button></div>
      </form>`,
    );
    const form = modal.querySelector<HTMLFormElement>('[data-form="declarative-definition"]');
    if (form) {
      updateDeclarativeBuilderAuthFields(form);
      updateDeclarativeBuilderControlState(form);
    }
  } catch (error) {
    closeModal();
    showError(error);
  }
}

async function switchDeclarativeBuilderMode(
  form: HTMLFormElement,
  mode: 'visual' | 'yaml',
): Promise<void> {
  if (form.dataset.builderMode === mode) return;
  if (mode === 'yaml') {
    const manifest = builderManifestFromForm(form);
    const formatted = await api<{ yaml: string }>(declarativeSourceBuilderActionPath('format'), {
      method: 'POST',
      body: JSON.stringify({ manifest }),
    });
    const editor = form.querySelector<HTMLTextAreaElement>('[name="manifestYaml"]');
    if (editor) editor.value = formatted.yaml;
  } else {
    const editor = form.querySelector<HTMLTextAreaElement>('[name="manifestYaml"]');
    if (!editor) throw new Error('The YAML editor is unavailable.');
    const manifest = await api<JsonObject>(declarativeSourceBuilderActionPath('parse'), {
      method: 'POST',
      body: JSON.stringify({ yaml: editor.value }),
    });
    const builder = declarativeBuilderStateFromManifest(manifest);
    if (!builder) {
      throw new Error('This manifest uses advanced components. Its full configuration remains available in YAML mode.');
    }
    const fields = form.querySelector<HTMLElement>('[data-builder-visual-fields]');
    if (fields) fields.innerHTML = renderDeclarativeBuilderFields(builder);
  }
  form.dataset.builderMode = mode;
  if (mode === 'visual') updateDeclarativeBuilderAuthFields(form);
  updateDeclarativeBuilderControlState(form);
  const visualButton = form.querySelector<HTMLButtonElement>('[data-action="builder-visual-mode"]');
  const yamlButton = form.querySelector<HTMLButtonElement>('[data-action="builder-yaml-mode"]');
  if (visualButton) visualButton.setAttribute('aria-pressed', String(mode === 'visual'));
  if (yamlButton) yamlButton.setAttribute('aria-pressed', String(mode === 'yaml'));
  visualButton?.classList.toggle('button-quiet', mode !== 'visual');
  yamlButton?.classList.toggle('button-quiet', mode !== 'yaml');
  const error = form.querySelector<HTMLElement>('[data-form-error]');
  error?.classList.add('hidden');
}

function addDeclarativeBuilderStream(form: HTMLFormElement): void {
  const list = form.querySelector<HTMLElement>('[data-builder-stream-list]');
  if (!list) return;
  const rows = [...list.querySelectorAll<HTMLElement>('[data-builder-stream-row]')];
  const existingNames = new Set(rows.map((row) => row.querySelector<HTMLInputElement>('[name="builderStreamName"]')?.value.trim()));
  let nextStreamNumber = rows.length + 1;
  while (existingNames.has(`stream_${nextStreamNumber}`)) nextStreamNumber += 1;
  const stream = {
    name: `stream_${nextStreamNumber}`,
    path: '',
    httpMethod: 'GET',
    recordPath: '',
    schemaJson: '{\n  "type": "object",\n  "properties": {}\n}',
    requestParametersJson: '{}',
    requestHeadersJson: '{}',
    requestBody: 'none' as const,
    requestBodyJson: '{}',
    pagination: 'none' as const,
    pageSize: '100',
    pageSizeInjection: 'request_parameter' as const,
    pageSizeFieldName: 'limit',
    pageSizeFieldPath: '',
    pageTokenInjection: 'request_parameter' as const,
    pageTokenFieldName: 'offset',
    pageTokenFieldPath: '',
    startFromPage: '0',
    injectOnFirstRequest: false,
    cursorValue: '',
    stopCondition: '',
  };
  list.insertAdjacentHTML('beforeend', renderDeclarativeBuilderStream(stream, rows.length, rows.length + 1));
  updateDeclarativeBuilderStreamRows(form);
  updateDeclarativeBuilderControlState(form);
}

function updateDeclarativeBuilderStreamRows(form: HTMLFormElement): void {
  const rows = [...form.querySelectorAll<HTMLElement>('[data-builder-stream-row]')];
  rows.forEach((row, index) => {
    const legend = row.querySelector('legend');
    const name = row.querySelector<HTMLInputElement>('[name="builderStreamName"]')?.value.trim();
    if (legend) legend.textContent = name || `Stream ${index + 1}`;
    let remove = row.querySelector<HTMLButtonElement>('[data-action="builder-remove-stream"]');
    if (rows.length > 1 && !remove) {
      row.insertAdjacentHTML('beforeend', '<button class="button button-quiet button-small" type="button" data-action="builder-remove-stream">Remove stream</button>');
      remove = row.querySelector<HTMLButtonElement>('[data-action="builder-remove-stream"]');
    }
    if (rows.length === 1) remove?.remove();
  });
}

async function openEditActor(role: 'source' | 'destination', id: string): Promise<void> {
  const actors = role === 'source' ? state.sources : state.destinations;
  const idKey = role === 'source' ? 'sourceId' : 'destinationId';
  const actor = actors.find((entry) => entry[idKey] === id);
  if (!actor) return;
  showModal('Edit connector', 'Update its name or configuration.', '<div class="loading-state"><span class="spinner" aria-label="Loading connector"></span></div>');
  try {
    const specification = await api<ConnectorSpecification>(`/${role === 'source' ? 'sources' : 'destinations'}/${encodeURIComponent(id)}/spec`);
    const connectorType = role === 'source' ? actor.sourceType : actor.destinationType;
    const oauth = actorOAuthDetails(specification);
    modal.innerHTML = modalFrame(
      `Edit ${role}`,
      `${actor.name} · ${role === 'source' ? actor.sourceType : actor.destinationType}`,
      `<form data-form="edit-actor" data-role="${role}" data-id="${escapeHtml(id)}" data-workspace-id="${escapeHtml(actor.workspaceId)}" data-connector-type="${escapeHtml(connectorType ?? '')}" class="modal-body">
        <div class="form-field"><label for="actor-name">Name</label><input id="actor-name" name="name" required maxlength="150" value="${escapeHtml(actor.name)}"></div>
        <div id="actor-config-fields" class="schema-fields">${renderSchemaObjectFields(specification.connectionSpecification, actor.configuration)}${oauth ? renderActorOAuthPanel(role, oauth, true) : ''}</div>
        <p class="form-error hidden" data-form-error></p>
        <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button>${oauth ? '<button class="button button-secondary" type="button" data-reauthorize-actor>Authorize and save</button>' : ''}<button class="button" type="submit">Save changes</button></div>
      </form>`,
    );
    const form = modal.querySelector<HTMLFormElement>('[data-form="edit-actor"]');
    if (form) {
      actorFormSpecs.set(form, specification);
      actorFormConfigurations.set(form, actor.configuration);
      const reauthorizeButton = form.querySelector<HTMLButtonElement>('[data-reauthorize-actor]');
      reauthorizeButton?.addEventListener('click', () => void reauthorizeActor(form));
    }
  } catch (error) {
    closeModal();
    showError(error);
  }
}

async function updateActorSchemaForm(form: HTMLFormElement): Promise<void> {
  const container = form.querySelector<HTMLElement>('#actor-config-fields');
  const selection = form.querySelector<HTMLSelectElement>('[data-connector-choice]');
  if (!container || !selection) return;
  const requestId = String(Number(form.dataset.schemaRequestId ?? '0') + 1);
  form.dataset.schemaRequestId = requestId;
  form.dataset.schemaLoading = 'true';
  const submitButton = form.querySelector<HTMLButtonElement>('[type="submit"]');
  if (submitButton) {
    submitButton.disabled = true;
    submitButton.textContent = 'Loading connector...';
  }
  const finishSchemaLoad = (ready = true): void => {
    if (form.dataset.schemaRequestId !== requestId) return;
    form.dataset.schemaLoading = 'false';
    if (submitButton) {
      submitButton.disabled = !ready;
      submitButton.textContent = 'Add ' + (form.dataset.role ?? 'source');
    }
  };
  const current = actorFormConfigurations.get(form) ?? {};
  actorFormSpecs.delete(form);
  if (selection.value.startsWith('declarative:')) {
    container.innerHTML = '<div class="loading-state"><span class="spinner" aria-label="Loading definition"></span></div>';
    try {
      const definitionId = selection.value.slice('declarative:'.length);
      const definition = await api<DeclarativeSourceDefinition>(declarativeSourceDefinitionsPath(definitionId));
      if (form.dataset.schemaRequestId !== requestId) return;
      const manifestSpec = isObject(definition.manifest.spec) ? definition.manifest.spec : {};
      const connectionSpecification = manifestSpec.connection_specification
        ?? manifestSpec.connectionSpecification;
      if (isObject(connectionSpecification)) {
        const schema = connectionSpecification as JsonSchema;
        actorFormSpecs.set(form, { connectionSpecification: schema });
        container.innerHTML = '<p class="definition-help">' + escapeHtml(definition.name) + ' · version '
          + definition.version + '</p>' + renderSchemaObjectFields(schema, current);
      } else {
        container.innerHTML = '<div class="form-field"><label for="actor-config-json">Configuration JSON</label>'
          + '<textarea id="actor-config-json" name="configurationJson" data-config-json required spellcheck="false">'
          + escapeHtml(JSON.stringify(current, null, 2))
          + '</textarea><small>' + escapeHtml(definition.name)
          + ' version ' + definition.version + '. Enter the source configuration described by its manifest.</small></div>';
      }
      finishSchemaLoad();
    } catch (error) {
      if (form.dataset.schemaRequestId !== requestId) return;
      container.innerHTML = '<p class="form-error">' + escapeHtml(errorMessage(error)) + '</p>';
      finishSchemaLoad(false);
    }
    return;
  }
  if (selection.value === 'builtin:jsonl-file' || selection.value === 'builtin:csv-file') {
    const fileFormat = selection.value === 'builtin:csv-file' ? 'CSV' : 'JSONL';
    container.innerHTML = '<div class="form-field"><label for="actor-config-json">Configuration JSON</label>'
      + '<textarea id="actor-config-json" name="configurationJson" data-config-json required spellcheck="false">'
      + escapeHtml(JSON.stringify(current, null, 2))
      + '</textarea><small>' + fileFormat
      + ' file paths are resolved from the control plane\'s working directory.</small></div>';
    finishSchemaLoad();
    return;
  }
  container.innerHTML = '<div class="loading-state"><span class="spinner" aria-label="Loading connector specification"></span></div>';
  try {
    const role = form.dataset.role === 'destination' ? 'destination' : 'source';
    const specification = await connectorSpecification(selection.value, role);
    if (form.dataset.schemaRequestId !== requestId) return;
    actorFormSpecs.set(form, specification);
    const oauth = actorOAuthDetails(specification);
    const oauthPanel = oauth === undefined ? '' : renderActorOAuthPanel(role, oauth);
    container.innerHTML = renderSchemaObjectFields(specification.connectionSpecification, current) + oauthPanel;
    finishSchemaLoad();
    if (submitButton && oauth !== undefined) submitButton.textContent = 'Authorize and add ' + role;
  } catch (error) {
    if (form.dataset.schemaRequestId !== requestId) return;
    container.innerHTML = '<p class="form-error">' + escapeHtml(errorMessage(error)) + '</p>';
    finishSchemaLoad(false);
  }
}

async function connectorSpecification(definitionId: string, role: 'source' | 'destination'): Promise<ConnectorSpecification> {
  if (definitionId.startsWith('builtin:')) {
    const connectorName = definitionId.slice('builtin:'.length);
    return api<ConnectorSpecification>(`/${role}_specifications/${encodeURIComponent(connectorName)}`);
  }
  const cached = connectorDetails.get(definitionId);
  if (cached?.specification) return cached.specification;
  const entry = await api<ConnectorEntry>(`/connector_catalog/${encodeURIComponent(definitionId)}`);
  connectorDetails.set(definitionId, entry);
  if (!entry.specification) throw new Error('The connector did not provide a configuration specification');
  return entry.specification;
}

function actorOAuthDetails(specification: ConnectorSpecification): ActorOAuthDetails | undefined {
  const advancedAuth = isObject(specification.advanced_auth) ? specification.advanced_auth : undefined;
  if (!advancedAuth || (advancedAuth.auth_flow_type !== undefined && advancedAuth.auth_flow_type !== 'oauth2.0')) {
    return undefined;
  }
  const oauth = isObject(advancedAuth.oauth_config_specification) ? advancedAuth.oauth_config_specification : undefined;
  const connectorInput = oauth && isObject(oauth.oauth_connector_input_specification)
    ? oauth.oauth_connector_input_specification
    : undefined;
  if (!connectorInput || typeof connectorInput.consent_url !== 'string'
    || typeof connectorInput.access_token_url !== 'string') return undefined;
  const userInputSchema = oauth ? oauthUserInputSchema(oauth.oauth_user_input_from_connector_config_specification) : undefined;
  const serverInputSchema = oauth ? oauthUserInputSchema(oauth.complete_oauth_server_input_specification) : undefined;
  return {
    ...(userInputSchema === undefined ? {} : { userInputSchema }),
    ...(serverInputSchema === undefined ? {} : { serverInputSchema }),
  };
}

function renderActorOAuthPanel(
  role: 'source' | 'destination',
  oauth: ActorOAuthDetails,
  optionalUserInputs = false,
): string {
  const oauthFields = oauth.userInputSchema
    ? renderSchemaObjectFields(
      optionalUserInputs ? optionalOAuthInputSchema(oauth.userInputSchema) : oauth.userInputSchema,
      {},
      [],
      'oauth',
    )
    : '';
  const oauthServerFields = oauth.serverInputSchema
    ? renderSchemaObjectFields(optionalOAuthInputSchema(oauth.serverInputSchema), {}, [], 'oauthserver')
    : '';
  return '<fieldset class="schema-group oauth-panel"><legend>Connect account</legend>'
    + '<p class="definition-help">Authorize this connector with its provider to finish connecting the ' + role + '.</p>'
    + oauthFields
    + (oauth.serverInputSchema
      ? '<fieldset class="schema-group"><legend>Application credentials</legend>'
        + '<p class="definition-help">Credentials are saved securely for this workspace. Leave these fields blank to reuse saved values.</p>'
        + oauthServerFields
        + '</fieldset>'
      : '')
    + '</fieldset>';
}

function optionalOAuthInputSchema(schema: JsonSchema): JsonSchema {
  const result: JsonSchema = { ...schema, required: [] };
  if (schema.properties) {
    result.properties = Object.fromEntries(
      Object.entries(schema.properties).map(([name, child]) => [name, optionalOAuthInputSchema(child)]),
    ) as Record<string, JsonSchema>;
  }
  if (schema.items) result.items = optionalOAuthInputSchema(schema.items);
  return result;
}

function missingOAuthInputFields(schema: JsonSchema, configuration: JsonObject, path: string[] = []): string[] {
  const missing: string[] = [];
  const properties = schema.properties ?? {};
  for (const name of schema.required ?? []) {
    if (!Object.hasOwn(configuration, name) || configuration[name] === '') {
      missing.push([...path, name].join('.'));
    }
  }
  for (const [name, property] of Object.entries(properties)) {
    const value = Object.hasOwn(configuration, name) ? configuration[name] : undefined;
    if (property.properties && isObject(value)) {
      missing.push(...missingOAuthInputFields(property, value as JsonObject, [...path, name]));
    } else if (property.items?.properties && Array.isArray(value)) {
      value.forEach((item, index) => {
        if (isObject(item)) {
          missing.push(...missingOAuthInputFields(property.items!, item as JsonObject, [...path, name, String(index)]));
        }
      });
    }
  }
  return missing;
}

function oauthUserInputSchema(value: unknown): JsonSchema | undefined {
  if (!isObject(value)) return undefined;
  const properties = isObject(value.properties)
    ? value.properties
    : Object.fromEntries(Object.entries(value).filter(([key, field]) => ![
      'type', '$schema', 'required', 'additionalProperties', 'title', 'description', 'examples',
    ].includes(key) && isObject(field)));
  if (Object.keys(properties).length === 0) return undefined;
  return {
    type: 'object',
    properties: properties as Record<string, JsonSchema>,
    ...(Array.isArray(value.required)
      ? { required: value.required.filter((name): name is string => typeof name === 'string') }
      : {}),
  };
}

function renderSchemaObjectFields(schema: JsonSchema, current: JsonObject, path: string[] = [], prefix = 'config'): string {
  const properties = schema.properties;
  if (!properties || Object.keys(properties).length === 0) {
    if (path.length === 0) {
      return `<div class="form-field"><label for="actor-config-json">Configuration JSON</label><textarea id="actor-config-json" name="configurationJson" data-${prefix}-json spellcheck="false">${escapeHtml(JSON.stringify(current, null, 2))}</textarea></div>`;
    }
    return `<div class="form-field"><label>${escapeHtml(schema.title ?? 'Configuration JSON')}</label><textarea data-${prefix}-path="${escapeHtml(JSON.stringify(path))}" data-${prefix}-kind="json" spellcheck="false">${escapeHtml(JSON.stringify(current, null, 2))}</textarea></div>`;
  }
  const required = new Set(schema.required ?? []);
  return Object.entries(properties).map(([name, property]) => {
    const value = Object.hasOwn(current, name) ? current[name] : undefined;
    return renderSchemaField(name, property, value, [...path, name], required.has(name), prefix);
  }).join('');
}

function renderSchemaField(name: string, schema: JsonSchema, value: JsonValue | undefined, path: string[], required: boolean, prefix: string): string {
  const title = schema.title ?? humanize(name);
  const description = schema.description ? `<small>${escapeHtml(schema.description)}</small>` : '';
  if (schema.properties && Object.keys(schema.properties).length > 0) {
    const objectValue = isObject(value) ? value as JsonObject : {};
    return `<fieldset class="schema-group"><legend>${escapeHtml(title)}${required ? ' <span class="required-marker">*</span>' : ''}</legend>${description}<div class="schema-group-fields">${renderSchemaObjectFields(schema, objectValue, path, prefix)}</div></fieldset>`;
  }
  const type = schemaType(schema);
  const common = 'data-' + prefix + '-path="' + escapeHtml(JSON.stringify(path)) + '"'
    + (required ? ' data-' + prefix + '-required="true" required' : '');
  if (schema.enum && schema.enum.length > 0) {
    const options = schema.enum.map((option) => `<option value="${escapeHtml(JSON.stringify(option))}"${JSON.stringify(option) === JSON.stringify(value ?? schema.default) ? ' selected' : ''}>${escapeHtml(option)}</option>`).join('');
    return `<div class="form-field"><label>${escapeHtml(title)}${required ? ' <span class="required-marker">*</span>' : ''}</label><select ${common} data-${prefix}-kind="enum">${options}</select>${description}</div>`;
  }
  if (type === 'boolean') {
    const checked = typeof value === 'boolean' ? value : schema.default === true;
    return `<label class="checkbox-field"><input type="checkbox" ${common} data-${prefix}-kind="boolean"${checked ? ' checked' : ''}><span><strong>${escapeHtml(title)}${required ? ' <span class="required-marker">*</span>' : ''}</strong>${description}</span></label>`;
  }
  if (type === 'array' || type === 'object' || type === 'unknown') {
    const fallback: JsonValue = type === 'array' ? [] : {};
    const content = value === undefined ? schema.default ?? fallback : value;
    return `<div class="form-field"><label>${escapeHtml(title)}${required ? ' <span class="required-marker">*</span>' : ''}</label><textarea ${common} data-${prefix}-kind="json" spellcheck="false">${escapeHtml(JSON.stringify(content, null, 2))}</textarea>${description}</div>`;
  }
  const sensitive = schema.airbyte_secret === true || schema.format === 'password'
    || /secret|password|token|api[_-]?key|private[_-]?key/iu.test(name);
  const inputType = sensitive ? 'password' : type === 'boolean' ? 'checkbox' : type === 'integer' || type === 'number' ? 'number' : 'text';
  const inputValue = value ?? schema.default;
  const attributes = (type === 'integer' ? ' step="1"' : type === 'number' ? ' step="any"' : '')
    + (sensitive ? ' autocomplete="new-password"' : '');
  return `<div class="form-field"><label for="${prefix}-${escapeHtml(encodePath(path))}">${escapeHtml(title)}${required ? ' <span class="required-marker">*</span>' : ''}</label><input id="${prefix}-${escapeHtml(encodePath(path))}" type="${inputType}" ${common} data-${prefix}-kind="${escapeHtml(type)}"${attributes}${inputValue === undefined ? '' : ` value="${escapeHtml(inputValue)}"`}>${description}</div>`;
}

const renderableSchemaTypes = new Set(['array', 'boolean', 'integer', 'number', 'object', 'string']);

function schemaType(schema: JsonSchema): string {
  const declaredTypes = typeof schema.type === 'string'
    ? [schema.type]
    : Array.isArray(schema.type) ? schema.type : [];
  const supportedType = declaredTypes.find((type): type is string => (
    typeof type === 'string' && type !== 'null' && renderableSchemaTypes.has(type)
  ));
  if (supportedType !== undefined) return supportedType;
  if (schema.properties) return 'object';
  if (schema.items) return 'array';
  return 'unknown';
}

function humanize(value: string): string {
  return value.replace(/([a-z0-9])([A-Z])/gu, '$1 $2').replaceAll('_', ' ').replaceAll('-', ' ')
    .replace(/\b\w/gu, (character) => character.toUpperCase());
}

function encodePath(path: string[]): string {
  return path.map((part) => part.replace(/[^a-z0-9_-]/giu, '-')).join('-');
}

function configurationFromForm(form: HTMLFormElement, prefix = 'config'): JsonObject {
  const jsonEditor = form.querySelector<HTMLTextAreaElement>('[data-' + prefix + '-json]');
  if (jsonEditor) {
    let configuration: unknown;
    try {
      configuration = parseEditableJson(jsonEditor.value);
    } catch (error) {
      throw new Error(`Configuration JSON is invalid: ${errorMessage(error)}`);
    }
    if (!isObject(configuration)) throw new Error('Configuration must be a JSON object');
    return configuration as JsonObject;
  }
  const configuration: JsonObject = {};
  for (const field of form.querySelectorAll<HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>('[data-' + prefix + '-path]')) {
    const path = JSON.parse(field.dataset[prefix + 'Path'] ?? '[]') as string[];
    if (path.length === 0) continue;
    const kind = field.dataset[prefix + 'Kind'];
    let value: JsonValue;
    if (field instanceof HTMLInputElement && kind === 'boolean') value = field.checked;
    else if (kind === 'enum') {
      const selected = parseEditableJson(field.value);
      value = selected as JsonValue;
    } else if (kind === 'json') {
      if (field.value.trim().length === 0) {
        if (field.dataset[prefix + 'Required'] === 'true') throw new Error(`Configuration field ${humanize(path.at(-1) ?? '')} is required`);
        continue;
      }
      try {
        value = parseEditableJson(field.value) as JsonValue;
      } catch (error) {
        throw new Error(humanize(path.at(-1) ?? 'Configuration') + ' must be valid JSON: ' + errorMessage(error));
      }
      const emptyOAuthValue = (isObject(value) && Object.keys(value).length === 0)
        || (Array.isArray(value) && value.length === 0);
      if (prefix === 'oauthserver' && emptyOAuthValue && field.dataset[prefix + 'Required'] !== 'true') continue;
    } else if (field instanceof HTMLInputElement && (kind === 'integer' || kind === 'number')) {
      if (field.value.length === 0) {
        if (field.required) throw new Error(`${humanize(path.at(-1) ?? '')} is required`);
        continue;
      }
      try {
        value = parseDecimalWithNumberFidelity(field.value);
      } catch (error) {
        throw new Error(`${humanize(path.at(-1) ?? '')} must be a valid ${kind}: ${errorMessage(error)}`);
      }
      if (kind === 'integer' && !Number.isInteger(value)) {
        throw new Error(`${humanize(path.at(-1) ?? '')} must be a valid ${kind}`);
      }
    } else {
      if (field.value.length === 0 && !field.required) continue;
      value = field.value;
    }
    setNestedValue(configuration, path, value);
  }
  return configuration;
}

function parseEditableJson(text: string): unknown {
  try {
    return parseJsonWithNumberFidelity(text);
  } catch (error) {
    if (error instanceof JsonNumberPrecisionError) {
      throw new Error('A number would lose precision. Enter it as a string to preserve its value.', { cause: error });
    }
    throw error;
  }
}

function setNestedValue(target: JsonObject, path: string[], value: JsonValue): void {
  let cursor = target;
  for (const segment of path.slice(0, -1)) {
    const existing = Object.hasOwn(cursor, segment) ? cursor[segment] : undefined;
    if (!isObject(existing)) setOwnJsonProperty(cursor, segment, {});
    cursor = cursor[segment] as JsonObject;
  }
  const last = path.at(-1);
  if (last !== undefined) setOwnJsonProperty(cursor, last, value);
}

function setOwnJsonProperty(target: JsonObject, key: string, value: JsonValue): void {
  Object.defineProperty(target, key, {
    value,
    enumerable: true,
    configurable: true,
    writable: true,
  });
}

function modalFrame(title: string, description: string, body: string): string {
  return `<div class="modal-header"><div><h2>${escapeHtml(title)}</h2><p>${escapeHtml(description)}</p></div><button class="button button-quiet button-small button-icon" type="button" aria-label="Close" data-modal-close>×</button></div>${body}`;
}

function showModal(title: string, description: string, body: string): void {
  modal.innerHTML = modalFrame(title, description, body);
  if (!modal.open) modal.showModal();
}

function closeModal(): void {
  if (modal.open) modal.close();
  discovery = undefined;
}

function displayFormError(form: HTMLFormElement, message: string): void {
  const error = form.querySelector<HTMLElement>('[data-form-error]');
  if (!error) {
    showToast(message, true);
    return;
  }
  error.textContent = message;
  error.classList.remove('hidden');
}

function updateConnectionSubmitState(): void {
  const button = modal.querySelector<HTMLButtonElement>(
    '[data-form="create-connection"] [type="submit"], [data-form="edit-connection"] [type="submit"]',
  );
  const selectedStreams = modal.querySelectorAll<HTMLInputElement>('[data-stream-selection]:checked');
  if (button) button.disabled = discovery === undefined || selectedStreams.length === 0
    || [...selectedStreams].some((selection) => !selection.closest('.stream-option')?.querySelector<HTMLSelectElement>('[data-stream-mode]')?.value);
}

const basicScheduleOptions = [
  { value: 'EVERY_15_MINUTES', label: 'Every 15 minutes' },
  { value: 'EVERY_1_HOUR', label: 'Every hour' },
  { value: 'EVERY_2_HOURS', label: 'Every 2 hours' },
  { value: 'EVERY_3_HOURS', label: 'Every 3 hours' },
  { value: 'EVERY_4_HOURS', label: 'Every 4 hours' },
  { value: 'EVERY_6_HOURS', label: 'Every 6 hours' },
  { value: 'EVERY_8_HOURS', label: 'Every 8 hours' },
  { value: 'EVERY_12_HOURS', label: 'Every 12 hours' },
  { value: 'EVERY_24_HOURS', label: 'Every 24 hours' },
];

function normalizeScheduleTiming(value: string): string {
  return value.toUpperCase().replace(/[^A-Z0-9]/gu, '');
}

function renderConnectionSchedule(schedule?: Connection['schedule']): string {
  const isCron = schedule?.scheduleType === 'cron';
  const cronDialect = isCron ? schedule.cronDialect ?? 'unix' : 'quartz';
  let selectedValue = isCron ? 'cron' : 'manual';
  let currentBasicOption: { value: string; label: string } | undefined;
  if (schedule?.scheduleType === 'basic' && schedule.basicTiming) {
    currentBasicOption = basicScheduleOptions.find((option) => (
      normalizeScheduleTiming(option.value) === normalizeScheduleTiming(schedule.basicTiming ?? '')
    ));
    if (currentBasicOption) selectedValue = currentBasicOption.value;
    else {
      currentBasicOption = { value: schedule.basicTiming, label: schedule.basicTiming.replaceAll('_', ' ') };
      selectedValue = currentBasicOption.value;
    }
  }
  const options = [
    '<option value="manual">Manual</option>',
    ...basicScheduleOptions.map((option) => `<option value="${escapeHtml(option.value)}"${selectedValue === option.value ? ' selected' : ''}>${escapeHtml(option.label)}</option>`),
    ...(currentBasicOption && !basicScheduleOptions.some((option) => option.value === currentBasicOption?.value)
      ? [`<option value="${escapeHtml(currentBasicOption.value)}" selected>${escapeHtml(currentBasicOption.label)}</option>`]
      : []),
    `<option value="cron"${isCron ? ' selected' : ''}>Cron expression</option>`,
  ];
  return `<div class="form-field"><label for="connection-schedule">Replication frequency</label><select id="connection-schedule" name="scheduleType" data-connection-schedule>${options.join('')}</select></div>
    <div data-cron-schedule-field${isCron ? '' : ' hidden'}><div class="form-field"><label for="connection-cron-expression">Cron expression</label><input id="connection-cron-expression" name="cronExpression" value="${escapeHtml(schedule?.cronExpression ?? '')}" placeholder="0 0 12 * * ?"${isCron ? ' required' : ' disabled'}></div>
    <div class="form-field"><label for="connection-cron-dialect">Cron format</label><select id="connection-cron-dialect" name="cronDialect"${isCron ? '' : ' disabled'}><option value="quartz"${cronDialect === 'quartz' ? ' selected' : ''}>Quartz (6 or 7 fields)</option><option value="unix"${cronDialect === 'unix' ? ' selected' : ''}>Unix (5 or 6 fields)</option></select></div>
    <div class="form-field"><label for="connection-cron-time-zone">Time zone</label><input id="connection-cron-time-zone" name="timeZone" value="${escapeHtml(schedule?.timeZone ?? 'UTC')}" placeholder="Europe/Berlin"${isCron ? ' required' : ' disabled'}></div></div>`;
}

function renderSchemaChangePolicy(policy: Connection['schemaChangePolicy'] = 'approve_changes'): string {
  const options: Array<[NonNullable<Connection['schemaChangePolicy']>, string]> = [
    ['propagate_all', 'Propagate all field and stream changes'],
    ['propagate_fields', 'Propagate field changes only'],
    ['approve_changes', 'Approve all changes myself'],
    ['stop_on_change', 'Stop future syncs'],
  ];
  return `<div class="form-field"><label for="connection-schema-policy">Schema change policy</label><select id="connection-schema-policy" name="schemaChangePolicy" data-schema-change-policy>${options.map(([value, label]) => `<option value="${value}"${policy === value ? ' selected' : ''}>${label}</option>`).join('')}</select><small>Choose how source schema updates are applied to this connection.</small></div>`;
}

function renderNamespaceSettings(connection?: Connection): string {
  const namespaceDefinition = connection?.namespaceDefinition ?? 'destination';
  const custom = namespaceDefinition === 'custom_format';
  return `<section class="connection-destination-settings">
    <div class="form-row">
      <div class="form-field"><label for="connection-namespace-definition">Destination namespace</label><select id="connection-namespace-definition" name="namespaceDefinition" data-namespace-definition><option value="destination"${namespaceDefinition === 'destination' ? ' selected' : ''}>Destination default</option><option value="source"${namespaceDefinition === 'source' ? ' selected' : ''}>Mirror source namespace</option><option value="custom_format"${custom ? ' selected' : ''}>Custom format</option></select><small>Choose where the connection writes its streams.</small></div>
      <div class="form-field" data-namespace-format-field${custom ? '' : ' hidden'}><label for="connection-namespace-format">Namespace format</label><input id="connection-namespace-format" name="namespaceFormat" value="${escapeHtml(connection?.namespaceFormat ?? '')}" placeholder="analytics_\${SOURCE_NAMESPACE}"${custom ? '' : ' disabled'}><small>Use \${SOURCE_NAMESPACE} to include each source namespace.</small></div>
    </div>
    <div class="form-field"><label for="connection-prefix">Destination stream prefix</label><input id="connection-prefix" name="prefix" value="${escapeHtml(connection?.prefix ?? '')}" placeholder="airbyte_"><small>Prepend this text to stream names in the destination.</small></div>
  </section>`;
}

function renderSchemaChangeSummary(connection: Connection): string {
  if (!connection.schemaChangesPending) return '';
  const summary = connection.schemaChangeSummary;
  const sections: Array<[string, string[] | undefined]> = [
    ['Streams added', summary?.addedStreams],
    ['Streams removed', summary?.removedStreams],
    ['Fields added', summary?.addedFields],
    ['Fields removed', summary?.removedFields],
    ['Field types changed', summary?.modifiedFields],
    ['Breaking changes', summary?.breakingChanges],
  ];
  const rows = sections.flatMap(([label, values]) => values?.length
    ? [`<li><strong>${label}:</strong> ${values.map(escapeHtml).join(', ')}</li>`]
    : []);
  return `<div class="discovery-hint"><strong>Source schema changes are ready to review.</strong>${rows.length > 0 ? `<ul>${rows.join('')}</ul>` : '<p>Discover streams and save the connection to apply the refreshed schema.</p>'}<p>Save changes to approve the refreshed schema.</p></div>`;
}

function renderConnectionTagSelector(selectedTagIds: string[] = []): string {
  return `<fieldset class="schema-group connection-tag-picker"><legend>Tags</legend><p class="definition-help">Choose up to 10 tags. Manage workspace tags from the Tags page.</p>${state.tags.length === 0
    ? '<p class="empty-inline">Create a workspace tag to organize this connection.</p>'
    : `<div class="connection-tag-options">${state.tags.map((tag) => `<label class="connection-tag-option"><input type="checkbox" name="tagIds" value="${escapeHtml(tag.tagId)}" data-connection-tag-choice${selectedTagIds.includes(tag.tagId) ? ' checked' : ''}><span class="connection-tag"><span class="tag-swatch" style="--tag-color:#${escapeHtml(tag.color)}"></span>${escapeHtml(tag.name)}</span></label>`).join('')}</div><small data-connection-tag-count>0 of 10 selected</small>`}</fieldset>`;
}

function updateConnectionTagSelectionState(form: HTMLFormElement): void {
  const checkboxes = [...form.querySelectorAll<HTMLInputElement>('[data-connection-tag-choice]')];
  const selected = checkboxes.filter((checkbox) => checkbox.checked).length;
  for (const checkbox of checkboxes) checkbox.disabled = !checkbox.checked && selected >= 10;
  const count = form.querySelector<HTMLElement>('[data-connection-tag-count]');
  if (count) count.textContent = `${selected} of 10 selected`;
}

function updateCronScheduleField(form: HTMLFormElement): void {
  const scheduleType = form.querySelector<HTMLSelectElement>('[data-connection-schedule]')?.value;
  const field = form.querySelector<HTMLElement>('[data-cron-schedule-field]');
  const active = scheduleType === 'cron';
  if (field) field.hidden = !active;
  for (const input of field?.querySelectorAll<HTMLInputElement | HTMLSelectElement>('input, select') ?? []) {
    input.disabled = !active;
    input.required = active;
  }
}

function updateNamespaceFields(form: HTMLFormElement): void {
  const definition = form.querySelector<HTMLSelectElement>('[data-namespace-definition]')?.value;
  const field = form.querySelector<HTMLElement>('[data-namespace-format-field]');
  const input = field?.querySelector<HTMLInputElement>('input[name="namespaceFormat"]');
  const custom = definition === 'custom_format';
  if (field) field.hidden = !custom;
  if (input) input.disabled = !custom;
}

async function openConnectionModal(): Promise<void> {
  if (state.sources.length === 0 || state.destinations.length === 0) {
    showToast('Add a source and a destination before creating a connection.');
    state.page = state.sources.length === 0 ? 'sources' : 'destinations';
    renderPage();
    return;
  }
  discovery = undefined;
  showModal('New connection', 'Choose a source and destination, then select the streams to sync.', `
    <form data-form="create-connection" class="modal-body">
      <div class="form-field"><label for="connection-name">Connection name</label><input id="connection-name" name="name" maxlength="150" placeholder="Source → destination"></div>
      <div class="form-row">
        <div class="form-field"><label for="connection-source">Source</label><select id="connection-source" name="sourceId" data-connection-source required>${state.sources.map((source) => `<option value="${escapeHtml(source.sourceId ?? '')}">${escapeHtml(source.name)} · ${escapeHtml(source.sourceType ?? '')}</option>`).join('')}</select></div>
        <div class="form-field"><label for="connection-destination">Destination</label><select id="connection-destination" name="destinationId" data-connection-destination required>${state.destinations.map((destination) => `<option value="${escapeHtml(destination.destinationId ?? '')}">${escapeHtml(destination.name)} · ${escapeHtml(destination.destinationType ?? '')}</option>`).join('')}</select></div>
      </div>
      ${renderConnectionSchedule()}
      ${renderNamespaceSettings()}
      ${renderSchemaChangePolicy()}
      ${renderConnectionTagSelector()}
      <div class="stream-discovery-heading"><div><span class="field-label">Streams</span><small>Discover available streams from the selected source.</small></div><button class="button button-secondary button-small" type="button" data-action="discover-streams">Discover streams</button></div>
      <div id="stream-results" class="stream-list"><p class="discovery-hint">Choose both connectors and discover streams to continue.</p></div>
      <p class="form-error hidden" data-form-error></p>
      <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit" disabled>Create connection</button></div>
    </form>`);
  const form = modal.querySelector<HTMLFormElement>('[data-form="create-connection"]');
  if (form) updateCronScheduleField(form);
  if (form) updateNamespaceFields(form);
  if (form) updateConnectionTagSelectionState(form);
}

async function openConnectionEditor(id: string): Promise<void> {
  const connection = state.connections.find((entry) => entry.connectionId === id);
  if (!connection) return;
  discovery = undefined;
  showModal('Edit connection', 'Update the stream selection, sync modes, name, or schedule.', `
    <form data-form="edit-connection" data-id="${escapeHtml(id)}" class="modal-body">
      <div class="form-field"><label for="connection-name">Connection name</label><input id="connection-name" name="name" required maxlength="150" value="${escapeHtml(connection.name)}"></div>
      <div class="form-row">
        <div class="form-field"><label>Source</label><p class="action-summary">${escapeHtml(actorName(state.sources, connection.sourceId))}</p><input type="hidden" name="sourceId" value="${escapeHtml(connection.sourceId)}"></div>
        <div class="form-field"><label>Destination</label><p class="action-summary">${escapeHtml(actorName(state.destinations, connection.destinationId))}</p><input type="hidden" name="destinationId" value="${escapeHtml(connection.destinationId)}"></div>
      </div>
      ${renderConnectionSchedule(connection.schedule)}
      ${renderNamespaceSettings(connection)}
      ${renderSchemaChangePolicy(connection.schemaChangePolicy)}
      ${renderSchemaChangeSummary(connection)}
      <div class="stream-discovery-heading"><div><span class="field-label">Streams</span><small>Review the streams and sync modes used by this connection.</small></div><button class="button button-secondary button-small" type="button" data-action="discover-streams">Discover streams</button></div>
      <div id="stream-results" class="stream-list"><p class="discovery-hint">Discover streams to continue.</p></div>
      <p class="form-error hidden" data-form-error></p>
      <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit" disabled>Save changes</button></div>
    </form>`);
  const form = modal.querySelector<HTMLFormElement>('[data-form="edit-connection"]');
  if (!form) return;
  updateCronScheduleField(form);
  updateNamespaceFields(form);
  try {
    await discoverConnectionStreams(form);
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

function openConnectionTagEditor(id: string): void {
  const connection = state.connections.find((entry) => entry.connectionId === id);
  if (!connection) return;
  showModal(
    'Edit connection tags',
    `Choose up to 10 tags for ${connection.name}.`,
    `<form data-form="edit-connection-tags" data-id="${escapeHtml(id)}" class="modal-body">
      ${renderConnectionTagSelector(connection.tags.map((tag) => tag.tagId))}
      <p class="form-error hidden" data-form-error></p>
      <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit">Save tags</button></div>
    </form>`,
  );
  const form = modal.querySelector<HTMLFormElement>('[data-form="edit-connection-tags"]');
  if (form) updateConnectionTagSelectionState(form);
}

function renderDiscoveredStreams(): void {
  const container = modal.querySelector<HTMLElement>('#stream-results');
  const form = modal.querySelector<HTMLFormElement>(
    '[data-form="create-connection"], [data-form="edit-connection"]',
  );
  const submit = form?.querySelector<HTMLButtonElement>('[type="submit"]');
  if (!container) return;
  if (discovery === undefined) {
    container.innerHTML = '<p class="discovery-hint">Choose both connectors and discover streams to continue.</p>';
    if (submit) submit.disabled = true;
    return;
  }
  if (discovery.length === 0) {
    container.innerHTML = '<p class="discovery-hint">No streams were discovered for this source.</p>';
    if (submit) submit.disabled = true;
    return;
  }
  const editingConnection = form?.dataset.form === 'edit-connection'
    ? state.connections.find((connection) => connection.connectionId === form.dataset.id)
    : undefined;
  container.innerHTML = discovery.map((stream, index) => {
    const settings = editingConnection
      ? connectionStreamSettings(editingConnection, stream, discovery ?? [])
      : undefined;
    const selected = editingConnection
      ? connectionStreamIsSelected(editingConnection, stream, discovery ?? [], settings ?? {})
      : true;
    const selectedMode = settings ? configuredConnectionMode(settings, stream.syncModes) : undefined;
    const savedMode = settings?.syncMode ?? settings?.sync_mode;
    const unavailable = typeof savedMode === 'string' && savedMode !== '' && selectedMode === undefined;
    const placeholder = unavailable
      ? '<option value="" selected disabled>Choose a replacement for ' + escapeHtml(savedMode) + '</option>' : '';
    const defaultMode = unavailable ? '' : selectedMode ?? defaultConnectionMode(stream.syncModes);
    const modes = stream.syncModes.map((mode) => `<option value="${escapeHtml(mode)}"${mode === defaultMode ? ' selected' : ''}>${escapeHtml(mode.replaceAll('_', ' '))}</option>`).join('');
    return `<label class="stream-option"><input type="checkbox" data-stream-selection data-stream-index="${index}"${selected ? ' checked' : ''}><span><strong>${escapeHtml(stream.streamName)}</strong><small>${escapeHtml(stream.streamNamespace ?? 'Default namespace')}</small></span><select data-stream-mode aria-label="Sync mode for ${escapeHtml(stream.streamName)}">${placeholder}${modes}</select></label>`;
  }).join('');
  updateConnectionSubmitState();
}

type StreamIdentity = { name?: string; namespace?: string | null };

function streamIdentity(value: unknown): StreamIdentity {
  if (!isObject(value)) return {};
  const descriptor = isObject(value.stream) ? value.stream : value;
  const name = typeof descriptor.name === 'string'
    ? descriptor.name
    : typeof descriptor.streamName === 'string' ? descriptor.streamName : undefined;
  const namespaceValue = descriptor.namespace !== undefined
    ? descriptor.namespace
    : descriptor.streamNamespace;
  const namespace = typeof namespaceValue === 'string' || namespaceValue === null
    ? namespaceValue
    : undefined;
  return { ...(name === undefined ? {} : { name }), ...(namespace === undefined ? {} : { namespace }) };
}

function streamIdentityMatches(
  value: unknown,
  property: StreamProperty,
  discovered: StreamProperty[],
): boolean {
  const identity = streamIdentity(value);
  if (identity.name !== property.streamName) return false;
  if (identity.namespace !== undefined) {
    return (identity.namespace ?? null) === (property.streamNamespace ?? null);
  }
  return discovered.filter((stream) => stream.streamName === property.streamName).length === 1;
}

function findConnectionConfigurationStream(
  connection: Connection,
  property: StreamProperty,
  discovered: StreamProperty[],
): Record<string, unknown> | undefined {
  return connection.configurations?.streams.find((stream) => (
    streamIdentityMatches(stream, property, discovered)
  ));
}

function findConnectionCatalogStream(
  connection: Connection,
  property: StreamProperty,
  discovered: StreamProperty[],
): Record<string, unknown> | undefined {
  return connection.catalog?.streams.find((stream) => (
    streamIdentityMatches(stream, property, discovered)
  ));
}

function catalogStreamConfiguration(stream: Record<string, unknown>): Record<string, unknown> {
  const descriptor = isObject(stream.stream) ? stream.stream : {};
  const { stream: _stream, sync_mode: syncMode, destination_sync_mode: destinationSyncMode, ...other } = stream;
  const name = typeof descriptor.name === 'string' ? descriptor.name : undefined;
  const namespaceValue = descriptor.namespace;
  return {
    ...other,
    ...(name === undefined ? {} : { name }),
    ...(typeof namespaceValue === 'string' || namespaceValue === null ? { namespace: namespaceValue } : {}),
    ...(typeof syncMode === 'string' ? { syncMode } : {}),
    ...(typeof destinationSyncMode === 'string' ? { destinationSyncMode } : {}),
  };
}

function connectionStreamSettings(
  connection: Connection,
  property: StreamProperty,
  discovered: StreamProperty[],
): Record<string, unknown> | undefined {
  const catalogStream = findConnectionCatalogStream(connection, property, discovered);
  const configurationStream = findConnectionConfigurationStream(connection, property, discovered);
  if (!catalogStream && !configurationStream) return undefined;
  return {
    ...(catalogStream ? catalogStreamConfiguration(catalogStream) : {}),
    ...(configurationStream ?? {}),
  };
}

function connectionStreamIsSelected(
  connection: Connection,
  property: StreamProperty,
  discovered: StreamProperty[],
  settings: Record<string, unknown>,
): boolean {
  const configuration = findConnectionConfigurationStream(connection, property, discovered);
  if (configuration) return configuration.selected !== false;
  if (findConnectionCatalogStream(connection, property, discovered)) return true;
  if (connection.configurations !== undefined || connection.catalog !== undefined) {
    return connection.schemaChangePolicy === 'propagate_all';
  }
  return settings.selected !== false;
}

const syncModePairs: Record<string, { syncMode: string; destinationSyncMode: string }> = {
  full_refresh_overwrite: { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' },
  full_refresh_overwrite_deduped: { syncMode: 'full_refresh', destinationSyncMode: 'append_dedup' },
  full_refresh_append: { syncMode: 'full_refresh', destinationSyncMode: 'append' },
  full_refresh_update: { syncMode: 'full_refresh', destinationSyncMode: 'update' },
  full_refresh_soft_delete: { syncMode: 'full_refresh', destinationSyncMode: 'soft_delete' },
  incremental_append: { syncMode: 'incremental', destinationSyncMode: 'append' },
  incremental_deduped_history: { syncMode: 'incremental', destinationSyncMode: 'append_dedup' },
  incremental_update: { syncMode: 'incremental', destinationSyncMode: 'update' },
  incremental_soft_delete: { syncMode: 'incremental', destinationSyncMode: 'soft_delete' },
};

function configuredConnectionMode(settings: Record<string, unknown>, supportedModes: string[]): string | undefined {
  const rawMode = typeof settings.syncMode === 'string'
    ? settings.syncMode
    : typeof settings.sync_mode === 'string' ? settings.sync_mode : undefined;
  if (!rawMode) return undefined;
  if (supportedModes.includes(rawMode)) return rawMode;
  const destinationMode = typeof settings.destinationSyncMode === 'string'
    ? settings.destinationSyncMode
    : typeof settings.destination_sync_mode === 'string' ? settings.destination_sync_mode : undefined;
  if (rawMode === 'full_refresh' || rawMode === 'incremental') {
    const candidate = Object.entries(syncModePairs).find(([, pair]) => (
      pair.syncMode === rawMode && pair.destinationSyncMode === destinationMode
    ))?.[0];
    return candidate && supportedModes.includes(candidate) ? candidate : undefined;
  }
  return undefined;
}

function defaultConnectionMode(syncModes: string[]): string {
  return syncModes.includes('full_refresh_overwrite')
    ? 'full_refresh_overwrite'
    : syncModes.includes('full_refresh_append')
      ? 'full_refresh_append'
      : syncModes[0] ?? '';
}

function connectionStreamConfigurationForUpdate(
  settings: Record<string, unknown> | undefined,
  property: StreamProperty,
  selected: boolean,
  mode: string,
): Record<string, unknown> {
  const preserved = { ...(settings ?? {}) };
  delete preserved.stream;
  delete preserved.streamName;
  delete preserved.streamNamespace;
  delete preserved.sync_mode;
  delete preserved.destination_sync_mode;
  const pair = syncModePairs[mode];
  return {
    ...preserved,
    name: property.streamName,
    ...(property.streamNamespace === undefined ? {} : { namespace: property.streamNamespace }),
    selected,
    ...(pair === undefined ? {} : { syncMode: mode, destinationSyncMode: pair.destinationSyncMode }),
  };
}

async function loadCatalog(): Promise<void> {
  state.catalogLoading = true;
  state.catalog = [];
  renderPage();
  try {
    const query = new URLSearchParams({ role: state.catalogRole, limit: '100' });
    if (state.catalogSearch.trim()) query.set('search', state.catalogSearch.trim());
    state.catalog = await allPages<ConnectorEntry>(`${apiBase}/connector_catalog?${query.toString()}`);
    state.catalogLoading = false;
    renderPage();
  } catch (error) {
    state.catalogLoading = false;
    showError(error);
  }
}

async function handleAction(action: string, button: HTMLButtonElement): Promise<void> {
  const id = button.dataset.id ?? '';
  const role = button.dataset.role;
  try {
    if (action === 'create-actor' && (role === 'source' || role === 'destination')) {
      await openCreateActor(role);
    } else if (action === 'manage-declarative-sources') {
      await openDeclarativeDefinitions();
    } else if (action === 'create-declarative-source') {
      await openDeclarativeDefinitionEditor();
    } else if (action === 'edit-declarative-source') {
      await openDeclarativeDefinitionEditor(id);
    } else if (action === 'builder-visual-mode' || action === 'builder-yaml-mode') {
      const form = button.closest<HTMLFormElement>('[data-form="declarative-definition"]');
      if (form) {
        try {
          await switchDeclarativeBuilderMode(form, action === 'builder-yaml-mode' ? 'yaml' : 'visual');
        } catch (error) {
          displayFormError(form, errorMessage(error));
        }
      }
    } else if (action === 'builder-add-stream') {
      const form = button.closest<HTMLFormElement>('[data-form="declarative-definition"]');
      if (form) addDeclarativeBuilderStream(form);
    } else if (action === 'builder-remove-stream') {
      const form = button.closest<HTMLFormElement>('[data-form="declarative-definition"]');
      button.closest('[data-builder-stream-row]')?.remove();
      if (form) updateDeclarativeBuilderStreamRows(form);
    } else if (action === 'delete-declarative-source') {
      const definition = await api<DeclarativeSourceDefinition>(declarativeSourceDefinitionsPath(id));
      if (!window.confirm(`Delete ${definition.name}?`)) return;
      await api<void>(declarativeSourceDefinitionsPath(id), { method: 'DELETE' });
      showToast(`Declarative source ${definition.name} deleted.`);
      await openDeclarativeDefinitions();
    } else if (action === 'create-from-catalog' && (role === 'source' || role === 'destination')) {
      await openCreateActor(role, id);
    } else if (action === 'edit-actor' && (role === 'source' || role === 'destination')) {
      await openEditActor(role, id);
    } else if (action === 'create-connection') {
      await openConnectionModal();
    } else if (action === 'edit-connection') {
      await openConnectionEditor(id);
    } else if (action === 'edit-connection-tags') {
      openConnectionTagEditor(id);
    } else if (action === 'clear-connection') {
      openConnectionJobModal(id, 'clear');
    } else if (action === 'refresh-connection') {
      openConnectionJobModal(id, 'refresh');
    } else if (action === 'open-catalog') {
      state.page = 'catalog';
      await loadCatalog();
    } else if (action === 'open-connections') {
      state.page = 'connections';
      renderPage();
    } else if (action === 'catalog-role' && (role === 'source' || role === 'destination')) {
      state.catalogRole = role;
      await loadCatalog();
    } else if (action === 'discover-streams') {
      await discoverConnectionStreams(button.closest<HTMLFormElement>('form'));
    } else if (action === 'check-actor' && (role === 'source' || role === 'destination')) {
      const result = await api<{ status: string; message?: string }>(`/${role === 'source' ? 'sources' : 'destinations'}/${encodeURIComponent(id)}/check`, { method: 'POST' });
      showToast(result.status === 'SUCCEEDED' ? `${capitalize(role)} check succeeded.` : result.message ?? `${capitalize(role)} check failed.`, result.status !== 'SUCCEEDED');
    } else if (action === 'delete-actor' && (role === 'source' || role === 'destination')) {
      const actor = (role === 'source' ? state.sources : state.destinations)
        .find((entry) => (role === 'source' ? entry.sourceId : entry.destinationId) === id);
      if (!actor || !window.confirm(`Delete ${actor.name}?`)) return;
      await api<void>(`/${role === 'source' ? 'sources' : 'destinations'}/${encodeURIComponent(id)}`, { method: 'DELETE' });
      showToast(`${capitalize(role)} retired.`);
      await loadWorkspaceData();
    } else if (action === 'sync-now') {
      const job = await api<Job>('/jobs', { method: 'POST', body: JSON.stringify({ connectionId: id, jobType: 'sync' }) });
      showToast(`Sync job ${job.jobId} started.`);
      await loadWorkspaceData();
    } else if (action === 'job-details' || action === 'refresh-job-details') {
      await openJobDetails(id);
    } else if (action === 'cancel-job') {
      await api(`/jobs/${encodeURIComponent(id)}`, { method: 'DELETE' });
      showToast('Job cancellation requested.');
      await loadWorkspaceData();
    } else if (action === 'connection-menu') {
      openConnectionActions(id);
    } else if (action === 'toggle-connection') {
      await updateConnectionStatus(id, button.dataset.status ?? 'inactive');
    } else if (action === 'delete-connection') {
      await deleteConnection(id);
    } else if (action === 'refresh-data') {
      if (apiIndicator.classList.contains('error')) await connectApplication();
      else await loadWorkspaceData();
    } else if (action === 'delete-workspace') {
      if (!state.loading) openDeleteWorkspaceModal();
    } else if (action === 'confirm-delete-workspace') {
      await deleteCurrentWorkspace(button);
    } else if (action === 'manage-api-application') {
      await openApiApplicationModal();
    } else if (action === 'create-tag') {
      openTagEditor();
    } else if (action === 'edit-tag') {
      openTagEditor(id);
    } else if (action === 'delete-tag') {
      await deleteWorkspaceTag(id);
    } else if (action === 'delete-api-application') {
      await deleteApiApplication(id, button.dataset.name ?? 'application');
    }
  } catch (error) {
    showError(error);
  }
}

function openDeleteWorkspaceModal(): void {
  const workspace = currentWorkspace();
  if (!workspace || state.workspaces.length < 2) return;
  showModal(
    'Delete workspace',
    `Permanently remove ${workspace.name} and its local data.`,
    `<div class="modal-body"><p>This removes the workspace’s actors, connections, definitions, tags, OAuth settings, secrets, sync history, and local sync state.</p><div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Keep workspace</button><button class="button button-danger" type="button" data-action="confirm-delete-workspace">Delete workspace</button></div></div>`,
  );
}

async function deleteCurrentWorkspace(button: HTMLButtonElement): Promise<void> {
  const workspace = currentWorkspace();
  if (!workspace || state.workspaces.length < 2 || state.loading) return;
  button.disabled = true;
  button.textContent = 'Deleting…';
  try {
    await api<void>(`/workspaces/${encodeURIComponent(workspace.workspaceId)}`, { method: 'DELETE' });
  } catch (error) {
    button.disabled = false;
    button.textContent = 'Delete workspace';
    throw error;
  }
  closeModal();
  state.workspaces = state.workspaces.filter((entry) => entry.workspaceId !== workspace.workspaceId);
  state.workspaceId = state.workspaces[0]?.workspaceId ?? '';
  renderWorkspaceSelect();
  showToast(`Workspace ${workspace.name} deleted.`);
  await loadWorkspaceData();
}

async function discoverConnectionStreams(form: HTMLFormElement | null): Promise<void> {
  if (!form) return;
  const sourceId = new FormData(form).get('sourceId');
  const destinationId = new FormData(form).get('destinationId');
  if (typeof sourceId !== 'string' || typeof destinationId !== 'string') return;
  const button = form.querySelector<HTMLButtonElement>('[data-action="discover-streams"]');
  if (button) {
    button.disabled = true;
    button.textContent = 'Discovering…';
  }
  try {
    const query = new URLSearchParams({ sourceId, destinationId });
    const result = await api<StreamPropertiesResponse>(`/streams?${query.toString()}`);
    discovery = result.streams;
    renderDiscoveredStreams();
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = 'Discover streams';
    }
  }
}

function openConnectionActions(id: string): void {
  const connection = state.connections.find((entry) => entry.connectionId === id);
  if (!connection) return;
  const nextStatus = connection.status === 'active' ? 'inactive' : 'active';
  const hasConfiguredStreams = connectionConfiguredStreams(connection).length > 0;
  showModal(
    connection.name,
    'Manage this pipeline.',
    `<div class="modal-body"><p class="action-summary">${escapeHtml(actorName(state.sources, connection.sourceId))} → ${escapeHtml(actorName(state.destinations, connection.destinationId))}</p><button class="button button-secondary" type="button" data-action="edit-connection" data-id="${escapeHtml(id)}">Edit connection</button><button class="button button-secondary" type="button" data-action="clear-connection" data-id="${escapeHtml(id)}"${hasConfiguredStreams ? '' : ' disabled'}>Clear destination data</button><button class="button button-secondary" type="button" data-action="refresh-connection" data-id="${escapeHtml(id)}"${hasConfiguredStreams ? '' : ' disabled'}>Refresh incremental streams</button><button class="button button-secondary" type="button" data-action="toggle-connection" data-id="${escapeHtml(id)}" data-status="${nextStatus}">${connection.status === 'active' ? 'Pause connection' : 'Activate connection'}</button><button class="button button-danger" type="button" data-action="delete-connection" data-id="${escapeHtml(id)}">Delete connection</button></div>`,
  );
}

type ConfiguredConnectionStream = {
  name: string;
  namespace?: string | null;
  syncMode?: string;
  destinationSyncMode?: string;
};

function connectionConfiguredStreams(connection: Connection): ConfiguredConnectionStream[] {
  return (connection.catalog?.streams ?? []).flatMap((configured) => {
    const stream = isObject(configured.stream) ? configured.stream : undefined;
    if (!stream || typeof stream.name !== 'string') return [];
    const namespace = stream.namespace;
    const syncMode = configured.sync_mode;
    const destinationSyncMode = configured.destination_sync_mode;
    return [{
      name: stream.name,
      ...(typeof namespace === 'string' || namespace === null ? { namespace } : {}),
      ...(typeof syncMode === 'string' ? { syncMode } : {}),
      ...(typeof destinationSyncMode === 'string' ? { destinationSyncMode } : {}),
    }];
  });
}

function connectionStreamSupportsRefresh(
  stream: ConfiguredConnectionStream,
  mode: 'remove_records' | 'retain_records',
): boolean {
  if (stream.syncMode !== 'incremental') return false;
  if (mode === 'remove_records') return stream.destinationSyncMode === 'append_dedup';
  return stream.destinationSyncMode === 'append' || stream.destinationSyncMode === 'append_dedup';
}

function openConnectionJobModal(id: string, jobType: 'clear' | 'refresh'): void {
  const connection = state.connections.find((entry) => entry.connectionId === id);
  if (!connection) return;
  const streams = connectionConfiguredStreams(connection);
  if (streams.length === 0) {
    showToast('Configure connection streams before creating this job.', true);
    return;
  }
  const mode: 'remove_records' | 'retain_records' = streams.some((stream) => (
    connectionStreamSupportsRefresh(stream, 'retain_records')
  )) ? 'retain_records' : 'remove_records';
  const refreshOptions = `<option value="retain_records"${mode === 'retain_records' ? ' selected' : ''}${streams.some((stream) => connectionStreamSupportsRefresh(stream, 'retain_records')) ? '' : ' disabled'}>Retain earlier records</option><option value="remove_records"${mode === 'remove_records' ? ' selected' : ''}${streams.some((stream) => connectionStreamSupportsRefresh(stream, 'remove_records')) ? '' : ' disabled'}>Remove earlier records</option>`;
  const streamOptions = streams.map((stream, index) => {
    const supportsRetain = connectionStreamSupportsRefresh(stream, 'retain_records');
    const supportsRemove = connectionStreamSupportsRefresh(stream, 'remove_records');
    const selected = jobType === 'clear' || (mode === 'retain_records' ? supportsRetain : supportsRemove);
    const disabled = jobType === 'refresh' && !selected;
    const namespaceLabel = stream.namespace ?? 'Default namespace';
    return `<label class="job-stream-option${disabled ? ' is-disabled' : ''}" data-job-stream-row data-retain-eligible="${supportsRetain}" data-remove-eligible="${supportsRemove}" data-eligible="${jobType === 'clear' || selected}"><input type="checkbox" data-job-stream data-stream-index="${index}" data-stream-name="${escapeHtml(stream.name)}" data-stream-namespace="${escapeHtml(stream.namespace ?? '')}" data-stream-namespace-present="${stream.namespace !== undefined}" data-stream-namespace-null="${stream.namespace === null}"${selected ? ' checked' : ''}${disabled ? ' disabled' : ''}><span><strong>${escapeHtml(stream.name)}</strong><small>${escapeHtml(namespaceLabel)}</small></span>${jobType === 'refresh' && disabled ? '<small class="job-stream-note">Not available for this refresh mode</small>' : ''}</label>`;
  }).join('');
  const refreshContent = jobType === 'refresh'
    ? `<div class="form-field"><label for="refresh-mode">Refresh behavior</label><select id="refresh-mode" name="refreshMode" data-refresh-mode>${refreshOptions}</select><small>Selected streams refresh while the other configured streams sync normally.</small></div>`
    : '<p class="action-summary">Clearing removes destination data and resets saved state for the selected streams.</p>';
  showModal(
    jobType === 'clear' ? 'Clear destination data' : 'Refresh incremental streams',
    `Choose streams for ${connection.name}.`,
    `<form data-form="create-connection-job" data-job-type="${jobType}" data-id="${escapeHtml(id)}" class="modal-body">
      ${refreshContent}
      <div class="stream-discovery-heading"><div><span class="field-label">Streams</span><small>${jobType === 'clear' ? 'All configured streams start selected.' : 'Streams are listed with the selected mode’s compatibility.'}</small></div></div>
      <div class="job-stream-list">${streamOptions}</div>
      <p class="discovery-hint" data-job-stream-hint></p>
      <p class="form-error hidden" data-form-error></p>
      <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit">${jobType === 'clear' ? 'Clear selected data' : 'Start refresh'}</button></div>
    </form>`,
  );
  const form = modal.querySelector<HTMLFormElement>('[data-form="create-connection-job"]');
  if (form) updateConnectionJobFormState(form);
}

function updateConnectionJobFormState(form: HTMLFormElement): void {
  const submit = form.querySelector<HTMLButtonElement>('[type="submit"]');
  const selected = form.querySelectorAll<HTMLInputElement>('[data-job-stream]:checked:not(:disabled)');
  if (submit) submit.disabled = selected.length === 0;
  const hint = form.querySelector<HTMLElement>('[data-job-stream-hint]');
  const jobType = form.dataset.jobType;
  if (hint) {
    const eligible = [...form.querySelectorAll<HTMLElement>('[data-job-stream-row]')]
      .filter((row) => row.dataset.eligible === 'true').length;
    hint.textContent = eligible === 0
      ? 'No configured streams support the selected refresh mode.'
      : selected.length === 0
        ? 'Select at least one stream to continue.'
        : jobType === 'clear'
          ? `${selected.length} stream${selected.length === 1 ? '' : 's'} selected for clearing.`
          : `${selected.length} compatible stream${selected.length === 1 ? '' : 's'} selected for refresh.`;
  }
}

function updateConnectionJobRefreshMode(form: HTMLFormElement): void {
  const mode = form.querySelector<HTMLSelectElement>('[data-refresh-mode]')?.value;
  if (mode !== 'remove_records' && mode !== 'retain_records') return;
  for (const row of form.querySelectorAll<HTMLElement>('[data-job-stream-row]')) {
    const checkbox = row.querySelector<HTMLInputElement>('[data-job-stream]');
    if (!checkbox) continue;
    const wasEligible = row.dataset.eligible === 'true';
    const eligible = row.dataset[mode === 'remove_records' ? 'removeEligible' : 'retainEligible'] === 'true';
    row.dataset.eligible = String(eligible);
    row.classList.toggle('is-disabled', !eligible);
    checkbox.disabled = !eligible;
    if (!eligible) checkbox.checked = false;
    else if (!wasEligible) checkbox.checked = true;
    const note = row.querySelector<HTMLElement>('.job-stream-note');
    if (note) note.remove();
    if (!eligible) {
      const span = row.querySelector('span');
      span?.insertAdjacentHTML('afterend', '<small class="job-stream-note">Not available for this refresh mode</small>');
    }
  }
  updateConnectionJobFormState(form);
}

function openTagEditor(tagId?: string): void {
  const tag = tagId ? state.tags.find((entry) => entry.tagId === tagId) : undefined;
  if (tagId && !tag) return;
  const mode = tag ? 'edit' : 'create';
  showModal(
    tag ? 'Edit tag' : 'Create tag',
    tag ? 'Update this workspace label.' : `Add a label to ${currentWorkspace()?.name ?? 'this workspace'}.`,
    `<form data-form="save-tag" data-mode="${mode}"${tag ? ` data-id="${escapeHtml(tag.tagId)}"` : ''} class="modal-body">
      <div class="form-field"><label for="tag-name">Tag name</label><input id="tag-name" name="name" required maxlength="30" value="${escapeHtml(tag?.name ?? '')}" placeholder="Priority data"><small>Use up to 30 characters.</small></div>
      <div class="form-field"><label for="tag-color">Color</label><input id="tag-color" name="color" type="color" value="#${escapeHtml(tag?.color ?? '4C7CF3')}" required></div>
      <p class="form-error hidden" data-form-error></p>
      <div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit">${tag ? 'Save tag' : 'Create tag'}</button></div>
    </form>`,
  );
}

async function deleteWorkspaceTag(tagId: string): Promise<void> {
  const tag = state.tags.find((entry) => entry.tagId === tagId);
  if (!tag || !window.confirm(`Delete the ${tag.name} tag?`)) return;
  await api<void>(`/tags/${encodeURIComponent(tagId)}`, { method: 'DELETE' });
  showToast(`Tag ${tag.name} deleted and removed from its connections.`);
  await loadWorkspaceData();
}

async function openApiApplicationModal(): Promise<void> {
  const { data: applications } = await api<{ data: ApiApplication[] }>('/applications');
  const application = applications[0];
  if (application) {
    showApiApplicationDetails(application);
    return;
  }
  showModal(
    'Create API application',
    'Create client credentials for API access.',
    `<form data-form="create-application" class="modal-body"><div class="form-field"><label for="application-name">Application name</label><input id="application-name" name="name" required maxlength="100" placeholder="Data operations"></div><p class="form-error hidden" data-form-error></p><div class="modal-footer"><button class="button button-secondary" type="button" data-modal-close>Cancel</button><button class="button" type="submit">Create application</button></div></form>`,
  );
}

function showApiApplicationDetails(application: ApiApplication): void {
  showModal(
    application.name,
    'Use these credentials to request an API access token.',
    `<div class="modal-body"><div class="form-field"><label for="application-client-id">Client ID</label><input id="application-client-id" value="${escapeHtml(application.clientId)}" readonly></div><div class="form-field"><label for="application-client-secret">Client secret</label><input id="application-client-secret" value="${escapeHtml(application.clientSecret)}" readonly></div><p class="action-summary">The application secret is encrypted in the local database and is available in these application details.</p><div class="modal-footer"><button class="button button-danger" type="button" data-action="delete-api-application" data-id="${escapeHtml(application.id)}" data-name="${escapeHtml(application.name)}">Delete application</button><button class="button button-secondary" type="button" data-modal-close>Done</button></div></div>`,
  );
}

async function deleteApiApplication(id: string, name: string): Promise<void> {
  if (!window.confirm(`Delete ${name}?`)) return;
  await api<ApiApplication>(`/applications/${encodeURIComponent(id)}`, { method: 'DELETE' });
  showToast(`Application ${name} deleted.`);
  await openApiApplicationModal();
}

async function updateConnectionStatus(id: string, status: string): Promise<void> {
  await api(`/connections/${encodeURIComponent(id)}`, { method: 'PATCH', body: JSON.stringify({ status }) });
  closeModal();
  showToast(status === 'active' ? 'Connection activated.' : 'Connection paused.');
  await loadWorkspaceData();
}

async function deleteConnection(id: string): Promise<void> {
  const connection = state.connections.find((entry) => entry.connectionId === id);
  if (!connection || !window.confirm(`Delete ${connection.name}?`)) return;
  await api(`/connections/${encodeURIComponent(id)}`, { method: 'DELETE' });
  closeModal();
  showToast('Connection retired.');
  await loadWorkspaceData();
}

async function requestAccessToken(
  clientId: string,
  clientSecret: string,
): Promise<{ accessToken: string; expiresAt: number }> {
  const response = await fetch(`${apiBase}/applications/token`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      client_id: clientId,
      client_secret: clientSecret,
      'grant-type': 'client_credentials',
    }),
  });
  const body = await response.json() as { access_token?: string; expires_in?: number; message?: string };
  if (!response.ok || typeof body.access_token !== 'string'
    || typeof body.expires_in !== 'number' || !Number.isFinite(body.expires_in) || body.expires_in <= 0) {
    throw new ApiError(response.status, body.message ?? 'Could not authenticate with these application credentials');
  }
  return { accessToken: body.access_token, expiresAt: Date.now() + body.expires_in * 1000 };
}

async function refreshAccessTokenIfNeeded(force = false): Promise<void> {
  const credentials = applicationCredentials;
  if (!credentials) return;
  if (!force && accessToken && Date.now() < accessTokenExpiresAt - 15_000) return;
  if (applicationTokenRefresh) return applicationTokenRefresh;

  const pending = requestAccessToken(credentials.clientId, credentials.clientSecret)
    .then((token) => {
      if (applicationCredentials !== credentials) return;
      accessToken = token.accessToken;
      accessTokenExpiresAt = token.expiresAt;
    })
    .catch((error: unknown) => {
      if (applicationCredentials === credentials && error instanceof ApiError && error.status === 401) {
        clearApplicationSession();
      }
      throw error;
    })
    .finally(() => {
      if (applicationTokenRefresh === pending) applicationTokenRefresh = undefined;
    });
  applicationTokenRefresh = pending;
  return pending;
}

function clearApplicationSession(): void {
  applicationSession++;
  accessToken = undefined;
  accessTokenExpiresAt = 0;
  applicationCredentials = undefined;
  applicationTokenRefresh = undefined;
  state.loading = false;
  if (jobRefreshTimer !== undefined) {
    window.clearInterval(jobRefreshTimer);
    jobRefreshTimer = undefined;
  }
}

async function submitLogin(form: HTMLFormElement): Promise<void> {
  const error = form.querySelector<HTMLElement>('[data-form-error]');
  const submit = form.querySelector<HTMLButtonElement>('[type="submit"]');
  if (submit) submit.disabled = true;
  if (error) error.classList.add('hidden');
  const values = new FormData(form);
  const credentials = {
    clientId: String(values.get('clientId') ?? ''),
    clientSecret: String(values.get('clientSecret') ?? ''),
  };
  applicationCredentials = credentials;
  try {
    await refreshAccessTokenIfNeeded(true);
    await loadApplication();
  } catch (cause) {
    clearApplicationSession();
    if (error) {
      error.textContent = errorMessage(cause);
      error.classList.remove('hidden');
    } else showToast(errorMessage(cause), true);
  } finally {
    if (submit) submit.disabled = false;
  }
}

async function submitCreateApplication(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  const submit = form.querySelector<HTMLButtonElement>('[type="submit"]');
  if (submit) submit.disabled = true;
  try {
    const application = await api<ApiApplication>('/applications', {
      method: 'POST',
      body: JSON.stringify({ name: values.get('name') }),
    });
    applicationCredentials = { clientId: application.clientId, clientSecret: application.clientSecret };
    try {
      await refreshAccessTokenIfNeeded(true);
    } catch (error) {
      showApiApplicationDetails(application);
      renderLogin('Your application is ready. Sign in with the credentials shown in the open application details.');
      showToast(errorMessage(error), true);
      return;
    }
    showApiApplicationDetails(application);
    showToast(`Application ${application.name} created.`);
    await loadApplication();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  } finally {
    if (submit) submit.disabled = false;
  }
}

async function submitCreateWorkspace(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  try {
    const workspace = await api<Workspace>('/workspaces', {
      method: 'POST',
      body: JSON.stringify({ name: values.get('name') }),
    });
    state.workspaces.push(workspace);
    state.workspaceId = workspace.workspaceId;
    renderWorkspaceSelect();
    showToast(`Workspace ${workspace.name} created.`);
    await loadWorkspaceData();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitSaveNotifications(form: HTMLFormElement): Promise<void> {
  const workspace = currentWorkspace();
  if (!workspace) {
    displayFormError(form, 'Select a workspace before saving notification settings.');
    return;
  }
  const values = new FormData(form);
  const submit = form.querySelector<HTMLButtonElement>('[type="submit"]');
  if (submit) submit.disabled = true;
  const notifications: JsonObject = { ...(workspace.notifications ?? {}) };
  const eventTypes = [
    'success',
    'failure',
    'connection_update',
    'connection_update_action_required',
  ] as const;
  for (const eventType of eventTypes) {
    const existingEvent = notifications[eventType];
    const eventSettings = typeof existingEvent === 'object' && existingEvent !== null && !Array.isArray(existingEvent)
      ? existingEvent
      : {};
    const existingWebhook = eventSettings.webhook;
    const webhookSettings = typeof existingWebhook === 'object'
      && existingWebhook !== null
      && !Array.isArray(existingWebhook)
      ? existingWebhook
      : {};
    const url = String(values.get(`${eventType}-url`) ?? '').trim();
    notifications[eventType] = {
      ...eventSettings,
      webhook: {
        ...webhookSettings,
        enabled: values.get(`${eventType}-enabled`) === 'on',
        ...(url.length === 0 ? { url: '' } : { url }),
      },
    };
  }
  try {
    const updated = await api<Workspace>(`/workspaces/${encodeURIComponent(workspace.workspaceId)}`, {
      method: 'PATCH',
      body: JSON.stringify({ notifications }),
    });
    state.workspaces = state.workspaces.map((entry) => (
      entry.workspaceId === updated.workspaceId ? updated : entry
    ));
    showToast('Webhook notification settings saved.');
    renderPage();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  } finally {
    if (submit) submit.disabled = false;
  }
}

async function submitSaveTag(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  const mode = form.dataset.mode;
  const tagId = form.dataset.id;
  if (mode !== 'create' && (mode !== 'edit' || !tagId)) {
    displayFormError(form, 'This tag is no longer available.');
    return;
  }
  const body = {
    name: values.get('name'),
    color: values.get('color'),
    ...(mode === 'create' ? { workspaceId: state.workspaceId } : {}),
  };
  try {
    const tag = mode === 'edit' && tagId
      ? await api<WorkspaceTag>(`/tags/${encodeURIComponent(tagId)}`, {
        method: 'PATCH',
        body: JSON.stringify(body),
      })
      : await api<WorkspaceTag>('/tags', {
        method: 'POST',
        body: JSON.stringify(body),
      });
    closeModal();
    showToast(`Tag ${tag.name} ${mode === 'edit' ? 'updated' : 'created'}.`);
    await loadWorkspaceData();
    state.page = 'tags';
    renderPage();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitDeclarativeDefinition(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  const mode = form.dataset.mode;
  let manifest: unknown;
  try {
    if (form.dataset.builderMode === 'visual') {
      manifest = builderManifestFromForm(form);
    } else {
      manifest = await api<JsonObject>(declarativeSourceBuilderActionPath('parse'), {
        method: 'POST',
        body: JSON.stringify({ yaml: values.get('manifestYaml') }),
      });
    }
  } catch (error) {
    displayFormError(form, errorMessage(error));
    return;
  }
  if (!isObject(manifest)) {
    displayFormError(form, 'Manifest must be a YAML object.');
    return;
  }
  try {
    if (mode === 'edit') {
      const definitionId = form.dataset.id;
      if (!definitionId) throw new Error('Choose a declarative source definition.');
      await api<DeclarativeSourceDefinition>(declarativeSourceDefinitionsPath(definitionId), {
        method: 'PUT',
        body: JSON.stringify({ manifest }),
      });
      showToast('Declarative source manifest updated.');
    } else {
      const definition = await api<DeclarativeSourceDefinition>(declarativeSourceDefinitionsPath(), {
        method: 'POST',
        body: JSON.stringify({ name: values.get('name'), manifest }),
      });
      showToast(`Declarative source ${definition.name} created.`);
    }
    await openDeclarativeDefinitions();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitCreateActor(form: HTMLFormElement): Promise<void> {
  const role = form.dataset.role;
  if (role !== 'source' && role !== 'destination') return;
  try {
    if (form.dataset.schemaLoading === 'true') {
      throw new Error('Wait for the selected connector configuration to finish loading.');
    }
    const body = createActorRequestBody(form, role);
    const specification = actorFormSpecs.get(form);
    const oauth = specification ? actorOAuthDetails(specification) : undefined;
    if (oauth) {
      await beginActorOAuth(form, role, body, oauth);
      return;
    }
    await api('/' + role + 's', {
      method: 'POST',
      body: JSON.stringify(body),
    });
    closeModal();
    showToast(capitalize(role) + ' added to this workspace.');
    await loadWorkspaceData();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

function createActorRequestBody(form: HTMLFormElement, role: 'source' | 'destination'): Record<string, unknown> {
  const values = new FormData(form);
  const body: Record<string, unknown> = {
    name: values.get('name'),
    workspaceId: state.workspaceId,
    configuration: configurationFromForm(form),
  };
  const connectorId = values.get('connectorId');
  if (typeof connectorId === 'string' && connectorId.startsWith('builtin:')) {
    body[role === 'source' ? 'sourceType' : 'destinationType'] = connectorId.slice('builtin:'.length);
  } else if (typeof connectorId === 'string' && connectorId.length > 0) {
    body.definitionId = role === 'source' && connectorId.startsWith('declarative:')
      ? connectorId.slice('declarative:'.length)
      : connectorId;
  } else {
    throw new Error('Choose a connector.');
  }
  return body;
}

async function beginActorOAuth(
  form: HTMLFormElement,
  role: 'source' | 'destination',
  requestBody: Record<string, unknown>,
  oauth: ActorOAuthDetails,
): Promise<void> {
  const actorTypeField = role + 'Type';
  const mode = form.dataset.form === 'edit-actor' ? 'edit' : 'create';
  const actorId = mode === 'edit' ? form.dataset.id : undefined;
  if (mode === 'edit' && !actorId) throw new Error('The saved ' + role + ' could not be identified.');
  const workspaceId = form.dataset.workspaceId ?? state.workspaceId;
  if (window.location.protocol !== 'https:') {
    throw new Error('Open the workbench through its HTTPS address to authorize this ' + role + '.');
  }
  if (typeof BroadcastChannel === 'undefined') {
    throw new Error('This browser does not support the secure OAuth return channel.');
  }
  const values = new FormData(form);
  const connectorId = values.get('connectorId');
  const connector = typeof connectorId === 'string' ? connectorDetails.get(connectorId) : undefined;
  const connectorType = form.dataset.connectorType
    || (typeof connectorId === 'string' && connectorId.startsWith('builtin:')
      ? connectorId.slice('builtin:'.length)
      : connector?.connectorType);
  if (!connectorType) throw new Error('The selected ' + role + ' connector could not be identified.');
  const nonce = crypto.randomUUID();
  const redirectUrl = new URL(window.location.href);
  redirectUrl.search = '';
  redirectUrl.hash = '';
  redirectUrl.searchParams.set('airbyte_oauth_callback', nonce);
  redirectUrl.searchParams.set('airbyte_oauth_actor', role);
  const oAuthInputConfiguration = configurationFromForm(form, 'oauth');
  const missingOAuthInputs = oauth.userInputSchema
    ? missingOAuthInputFields(oauth.userInputSchema, oAuthInputConfiguration)
    : [];
  if (missingOAuthInputs.length > 0) {
    throw new Error('Enter all required OAuth configuration fields: ' + missingOAuthInputs.join(', ') + '.');
  }
  const serverOAuthConfiguration = configurationFromForm(form, 'oauthserver');
  if (Object.keys(serverOAuthConfiguration).length > 0 && oauth.serverInputSchema) {
    const missingFields = missingOAuthInputFields(oauth.serverInputSchema, serverOAuthConfiguration);
    if (missingFields.length > 0) {
      throw new Error('Enter all required OAuth application credentials: ' + missingFields.join(', ') + '.');
    }
  }
  const popup = window.open('about:blank', 'airbyte-' + role + '-oauth', 'popup,width=620,height=760');
  if (!popup) throw new Error('Allow a popup to authorize this ' + role + ', then try again.');
  popup.opener = null;
  let channel: BroadcastChannel;
  try {
    channel = new BroadcastChannel('airbyte-' + role + '-oauth:' + nonce);
  } catch (error) {
    popup.close();
    throw error;
  }
  const disabledControls = Array.from(form.elements)
    .filter(isOAuthFormControl)
    .map((element) => ({ element, wasDisabled: element.disabled }));
  const flow: PendingOAuthFlow = {
    role,
    mode,
    workspaceId,
    ...(actorId === undefined ? {} : { actorId }),
    popup,
    channel,
    form,
    requestBody: { ...requestBody, [actorTypeField]: connectorType },
    disabledControls,
  };
  pendingOAuthFlow = flow;
  for (const item of disabledControls) item.element.disabled = true;
  channel.onmessage = (event: MessageEvent<unknown>) => {
    if (pendingOAuthFlow !== flow || !isObject(event.data)
      || event.data.type !== 'airbyte-' + role + '-oauth-result') return;
    const secretId = typeof event.data.secretId === 'string' && event.data.secretId.length <= 2048
      ? event.data.secretId
      : undefined;
    const error = typeof event.data.error === 'string' && event.data.error.length <= 128
      ? event.data.error
      : undefined;
    void completeActorOAuth(flow, secretId, error);
  };
  flow.closeWatcher = window.setInterval(() => {
    if (!popup.closed || pendingOAuthFlow !== flow) return;
    if (flow.closeWatcher !== undefined) window.clearInterval(flow.closeWatcher);
    window.setTimeout(() => {
      if (pendingOAuthFlow !== flow) return;
      cancelActorOAuth(flow);
      displayFormError(form, 'The authorization window was closed before ' + role + ' authorization finished.');
    }, 750);
  }, 500);

  try {
    if (Object.keys(serverOAuthConfiguration).length > 0) {
      await api('/workspaces/' + encodeURIComponent(workspaceId) + '/oauthCredentials', {
        method: 'PUT',
        body: JSON.stringify({
          actorType: role,
          name: connectorType,
          configuration: serverOAuthConfiguration,
        }),
      });
    }
    const response = await api<{ redirect_url?: string }>('/' + role + 's/initiateOAuth', {
      method: 'POST',
      body: JSON.stringify({
        workspaceId,
        [actorTypeField]: connectorType,
        redirectUrl: redirectUrl.toString(),
        oAuthInputConfiguration,
      }),
    });
    if (pendingOAuthFlow !== flow) return;
    if (typeof response.redirect_url !== 'string') throw new Error('The ' + role + ' authorization URL was not returned.');
    const providerUrl = new URL(response.redirect_url);
    if (providerUrl.protocol !== 'https:') throw new Error('The provider authorization URL must use HTTPS.');
    popup.location.href = providerUrl.toString();
  } catch (error) {
    cancelActorOAuth(flow);
    throw error;
  }
}

function isOAuthFormControl(element: Element): element is OAuthFormControl {
  return element instanceof HTMLInputElement || element instanceof HTMLSelectElement
    || element instanceof HTMLTextAreaElement || element instanceof HTMLButtonElement;
}

function releaseActorOAuth(flow: PendingOAuthFlow): void {
  if (flow.closeWatcher !== undefined) window.clearInterval(flow.closeWatcher);
  flow.channel.close();
  for (const item of flow.disabledControls) item.element.disabled = item.wasDisabled;
}

function cancelActorOAuth(flow: PendingOAuthFlow): void {
  if (pendingOAuthFlow !== flow) return;
  pendingOAuthFlow = undefined;
  releaseActorOAuth(flow);
  if (!flow.popup.closed) flow.popup.close();
}

async function completeActorOAuth(
  flow: PendingOAuthFlow,
  secretId: string | undefined,
  error: string | undefined,
): Promise<void> {
  if (pendingOAuthFlow !== flow) return;
  pendingOAuthFlow = undefined;
  releaseActorOAuth(flow);
  if (!flow.popup.closed) flow.popup.close();
  if (!secretId) {
    displayFormError(
      flow.form,
      error
        ? capitalize(flow.role) + ' authorization could not be completed: ' + error
        : 'The provider did not return ' + flow.role + ' credentials.',
    );
    return;
  }
  try {
    const endpoint = flow.mode === 'edit'
      ? '/' + flow.role + 's/' + encodeURIComponent(flow.actorId ?? '')
      : '/' + flow.role + 's';
    await api(endpoint, {
      method: flow.mode === 'edit' ? 'PATCH' : 'POST',
      body: JSON.stringify({ ...flow.requestBody, secretId }),
    });
    closeModal();
    showToast(capitalize(flow.role) + (flow.mode === 'edit' ? ' updated.' : ' added to this workspace.'));
    await loadWorkspaceData();
  } catch (saveError) {
    displayFormError(flow.form, errorMessage(saveError));
  }
}

async function reauthorizeActor(form: HTMLFormElement): Promise<void> {
  const role = form.dataset.role;
  const specification = actorFormSpecs.get(form);
  const oauth = specification ? actorOAuthDetails(specification) : undefined;
  if ((role !== 'source' && role !== 'destination') || !oauth) return;
  if (!form.reportValidity()) return;
  const values = new FormData(form);
  try {
    await beginActorOAuth(form, role, {
      name: values.get('name'),
      configuration: configurationFromForm(form),
    }, oauth);
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitEditActor(form: HTMLFormElement): Promise<void> {
  const role = form.dataset.role;
  const id = form.dataset.id;
  if ((role !== 'source' && role !== 'destination') || !id) return;
  const values = new FormData(form);
  try {
    const body = {
      name: values.get('name'),
      configuration: configurationFromForm(form),
    };
    await api(`/${role === 'source' ? 'sources' : 'destinations'}/${encodeURIComponent(id)}`, {
      method: 'PATCH',
      body: JSON.stringify(body),
    });
    closeModal();
    showToast(`${capitalize(role)} updated.`);
    await loadWorkspaceData();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

function connectionScheduleFromForm(values: FormData): Connection['schedule'] {
  const scheduleType = String(values.get('scheduleType') ?? 'manual');
  if (scheduleType === 'cron') {
    return { scheduleType: 'cron', cronExpression: String(values.get('cronExpression') ?? '').trim(),
      cronDialect: values.get('cronDialect') === 'unix' ? 'unix' : 'quartz',
      timeZone: String(values.get('timeZone') ?? 'UTC').trim() };
  }
  if (scheduleType === 'manual') return { scheduleType: 'manual' };
  return { scheduleType: 'basic', basicTiming: scheduleType };
}

async function submitCreateConnection(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  if (discovery === undefined) {
    displayFormError(form, 'Discover streams before creating this connection.');
    return;
  }
  const streams: Array<Record<string, unknown>> = [];
  for (const selection of form.querySelectorAll<HTMLInputElement>('[data-stream-selection]:checked')) {
    const index = Number(selection.dataset.streamIndex);
    const property = discovery[index];
    const mode = selection.closest('.stream-option')?.querySelector<HTMLSelectElement>('[data-stream-mode]')?.value;
    if (!property || !mode) continue;
    streams.push({
      name: property.streamName,
      ...(property.streamNamespace === undefined ? {} : { namespace: property.streamNamespace }),
      syncMode: mode,
    });
  }
  if (streams.length === 0) {
    displayFormError(form, 'Select at least one stream to sync.');
    return;
  }
  const body: Record<string, unknown> = {
    sourceId: values.get('sourceId'),
    destinationId: values.get('destinationId'),
    name: values.get('name'),
    schedule: connectionScheduleFromForm(values),
    namespaceDefinition: values.get('namespaceDefinition'),
    ...(values.has('namespaceFormat') ? { namespaceFormat: values.get('namespaceFormat') } : {}),
    prefix: values.get('prefix'),
    schemaChangePolicy: values.get('schemaChangePolicy'),
    tagIds: values.getAll('tagIds').map((tagId) => String(tagId)),
    configurations: { streams },
  };
  try {
    const connection = await api<Connection>('/connections', { method: 'POST', body: JSON.stringify(body) });
    closeModal();
    showToast(`${connection.name} created.`);
    await loadWorkspaceData();
    state.page = 'connections';
    renderPage();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitEditConnection(form: HTMLFormElement): Promise<void> {
  const values = new FormData(form);
  const connectionId = form.dataset.id;
  if (!connectionId) {
    displayFormError(form, 'This connection is no longer available.');
    return;
  }
  const connection = state.connections.find((entry) => entry.connectionId === connectionId);
  if (!connection) {
    displayFormError(form, 'This connection is no longer available.');
    return;
  }
  if (discovery === undefined) {
    displayFormError(form, 'Discover streams before saving this connection.');
    return;
  }
  const streams: Array<Record<string, unknown>> = [];
  for (const [index, property] of discovery.entries()) {
    const selection = form.querySelector<HTMLInputElement>(`[data-stream-selection][data-stream-index="${index}"]`);
    const mode = selection?.closest('.stream-option')?.querySelector<HTMLSelectElement>('[data-stream-mode]')?.value;
    if (!selection) continue;
    if (selection.checked && !mode) {
      displayFormError(form, `Choose a sync mode for ${property.streamName}.`);
      return;
    }
    const settings = connectionStreamSettings(connection, property, discovery);
    streams.push(connectionStreamConfigurationForUpdate(settings, property, selection.checked, mode ?? ''));
  }
  if (!streams.some((stream) => stream.selected === true)) {
    displayFormError(form, 'Select at least one stream to sync.');
    return;
  }
  const body = {
    name: values.get('name'),
    schedule: connectionScheduleFromForm(values),
    namespaceDefinition: values.get('namespaceDefinition'),
    ...(values.has('namespaceFormat') ? { namespaceFormat: values.get('namespaceFormat') } : {}),
    prefix: values.get('prefix'),
    schemaChangePolicy: values.get('schemaChangePolicy'),
    configurations: {
      ...(connection.configurations ?? {}),
      streams,
    },
  };
  try {
    const updated = await api<Connection>(`/connections/${encodeURIComponent(connectionId)}`, {
      method: 'PATCH',
      body: JSON.stringify(body),
    });
    closeModal();
    showToast(`${updated.name} updated.`);
    await loadWorkspaceData();
    state.page = 'connections';
    renderPage();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitEditConnectionTags(form: HTMLFormElement): Promise<void> {
  const connectionId = form.dataset.id;
  if (!connectionId || !state.connections.some((connection) => connection.connectionId === connectionId)) {
    displayFormError(form, 'This connection is no longer available.');
    return;
  }
  const tagIds = new FormData(form).getAll('tagIds').map((tagId) => String(tagId));
  try {
    await api<Connection>(`/connections/${encodeURIComponent(connectionId)}`, {
      method: 'PATCH',
      body: JSON.stringify({ tagIds }),
    });
    closeModal();
    showToast('Connection tags updated.');
    await loadWorkspaceData();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

async function submitConnectionJob(form: HTMLFormElement): Promise<void> {
  const connectionId = form.dataset.id;
  const jobType = form.dataset.jobType;
  if (!connectionId || (jobType !== 'clear' && jobType !== 'refresh')) {
    displayFormError(form, 'This connection job is no longer available.');
    return;
  }
  const streamDescriptors = [...form.querySelectorAll<HTMLInputElement>('[data-job-stream]:checked:not(:disabled)')]
    .flatMap((checkbox) => {
      const name = checkbox.dataset.streamName;
      if (!name) return [];
      const descriptor: { name: string; namespace?: string | null } = { name };
      if (checkbox.dataset.streamNamespacePresent === 'true') {
        descriptor.namespace = checkbox.dataset.streamNamespaceNull === 'true'
          ? null
          : checkbox.dataset.streamNamespace ?? '';
      }
      return [descriptor];
    });
  if (streamDescriptors.length === 0) {
    displayFormError(form, 'Select at least one compatible stream.');
    return;
  }
  const values = new FormData(form);
  const body: Record<string, unknown> = {
    connectionId,
    jobType,
    streamDescriptors,
  };
  if (jobType === 'refresh') {
    const refreshMode = values.get('refreshMode');
    if (refreshMode !== 'remove_records' && refreshMode !== 'retain_records') {
      displayFormError(form, 'Choose a refresh behavior.');
      return;
    }
    body.refreshMode = refreshMode;
  } else {
    const labels = streamDescriptors.map((stream) => (
      stream.namespace ? `${stream.namespace}.${stream.name}` : stream.name
    ));
    const description = labels.length <= 4 ? labels.join(', ') : `${labels.slice(0, 4).join(', ')} and ${labels.length - 4} more`;
    if (!window.confirm(`Clear destination data and reset saved state for ${description}?`)) return;
  }
  try {
    const job = await api<Job>('/jobs', { method: 'POST', body: JSON.stringify(body) });
    closeModal();
    showToast(`${capitalize(jobType)} job ${job.jobId} started.`);
    state.page = 'jobs';
    await loadWorkspaceData();
    renderPage();
  } catch (error) {
    displayFormError(form, errorMessage(error));
  }
}

function showError(error: unknown): void {
  if (isUnauthorized(error)) {
    clearApplicationSession();
    renderLogin('Your API session needs to be refreshed. Sign in to continue.');
    return;
  }
  showToast(errorMessage(error), true);
}

function currentWorkspace(): Workspace | undefined {
  return state.workspaces.find((workspace) => workspace.workspaceId === state.workspaceId);
}

function actorName(actors: ActorResource[], id: string): string {
  const key = actors === state.sources ? 'sourceId' : 'destinationId';
  return actors.find((actor) => actor[key] === id)?.name ?? 'Deleted connector';
}

function connectionName(id: string): string {
  return state.connections.find((connection) => connection.connectionId === id)?.name ?? 'Connection';
}

function formatSchedule(schedule: Connection['schedule']): string {
  if (schedule.scheduleType === 'basic') return (schedule.basicTiming ?? '').replaceAll('_', ' ').toLowerCase();
  if (schedule.scheduleType === 'cron') return `Cron · ${schedule.cronExpression ?? ''} · ${schedule.timeZone ?? 'UTC'}`;
  return 'Manual';
}

function formatDate(value: string | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.valueOf())) return escapeHtml(value);
  return new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short' }).format(date);
}

function formatNumber(value: number | undefined): string {
  return value === undefined ? '—' : new Intl.NumberFormat().format(value);
}

function statusBadge(status: string): string {
  return `<span class="status-badge status-${escapeHtml(status.toLowerCase())}">${escapeHtml(status)}</span>`;
}

function jobStatusBadge(job: Job): string {
  return statusBadge(job.status === 'running' && job.cancelRequestedAt ? 'cancelling' : job.status);
}

function capitalize(value: string): string {
  return value.length === 0 ? value : value[0]!.toUpperCase() + value.slice(1);
}

function canCancel(job: Job): boolean {
  return !job.cancelRequestedAt && (job.status === 'pending' || job.status === 'running'
    || job.status === 'incomplete' && job.nextAttemptAt !== undefined);
}

function escapeHtml(value: unknown): string {
  return String(value ?? '').replace(/[&<>"']/gu, (character) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;',
  })[character] ?? character);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isUnauthorized(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function showToast(message: string, error = false): void {
  const toast = document.createElement('div');
  toast.className = `toast${error ? ' error' : ''}`;
  toast.textContent = message;
  toastRegion.append(toast);
  window.setTimeout(() => toast.remove(), 4500);
}

function updateJobRefreshTimer(): void {
  if (jobRefreshTimer !== undefined) {
    window.clearInterval(jobRefreshTimer);
    jobRefreshTimer = undefined;
  }
  const hasActiveJobs = state.jobs.some((job) => job.status === 'pending' || job.status === 'running');
  if (hasActiveJobs) {
    jobRefreshTimer = window.setInterval(() => void loadWorkspaceData(), 5000);
  }
}

document.addEventListener('click', (event) => {
  if (!(event.target instanceof Element)) return;
  const pageButton = event.target.closest<HTMLButtonElement>('[data-page]');
  if (pageButton?.dataset.page) {
    const page = pageButton.dataset.page as View;
    if (page === 'catalog') void loadCatalog();
    state.page = page;
    renderPage();
    main.focus({ preventScroll: true });
    return;
  }
  const actionButton = event.target.closest<HTMLButtonElement>('[data-action]');
  if (actionButton?.dataset.action) void handleAction(actionButton.dataset.action, actionButton);
});

document.addEventListener('toggle', (event) => {
  if (!(event.target instanceof HTMLDetailsElement)
    || !event.target.matches('[data-builder-options-section]')) return;
  const form = event.target.closest<HTMLFormElement>('[data-form="declarative-definition"]');
  if (form) updateDeclarativeBuilderControlState(form);
}, true);

document.addEventListener('change', (event) => {
  if (!(event.target instanceof Element)) return;
  if (event.target instanceof HTMLSelectElement && event.target.id === 'workspace-select') {
    state.workspaceId = event.target.value;
    state.connectionTagFilter = '';
    void loadWorkspaceData();
    return;
  }
  if (event.target instanceof HTMLSelectElement && event.target.matches('[data-connection-tag-filter]')) {
    state.connectionTagFilter = event.target.value;
    renderPage();
    return;
  }
  if (event.target.matches('[data-connection-tag-choice]')) {
    const form = event.target.closest<HTMLFormElement>('form');
    if (form) updateConnectionTagSelectionState(form);
  }
  if (event.target.matches('[data-builder-auth]')) {
    const form = event.target.closest<HTMLFormElement>('[data-form="declarative-definition"]');
    if (form) updateDeclarativeBuilderAuthFields(form);
  }
  if (event.target.matches('[data-builder-request-body-kind], [data-builder-pagination], [data-builder-page-size-injection], [data-builder-page-token-injection]')) {
    const row = event.target.closest<HTMLElement>('[data-builder-stream-row]');
    const form = event.target.closest<HTMLFormElement>('[data-form="declarative-definition"]');
    if (row) updateDeclarativeBuilderStreamFields(row);
    if (form) updateDeclarativeBuilderControlState(form);
  }
  if (event.target.matches('[data-stream-selection], [data-stream-mode]')) {
    updateConnectionSubmitState();
  }
  if (event.target.matches('[data-namespace-definition]')) {
    const form = event.target.closest<HTMLFormElement>('form');
    if (form) updateNamespaceFields(form);
  }
  if (event.target.matches('[data-job-stream]')) {
    const form = event.target.closest<HTMLFormElement>('[data-form="create-connection-job"]');
    if (form) updateConnectionJobFormState(form);
  }
  if (event.target instanceof HTMLSelectElement && event.target.matches('[data-refresh-mode]')) {
    const form = event.target.form;
    if (form) updateConnectionJobRefreshMode(form);
  }
  if (event.target instanceof HTMLSelectElement && event.target.matches('[data-connection-schedule]')) {
    const form = event.target.form;
    if (form) updateCronScheduleField(form);
  }
  if (event.target instanceof HTMLSelectElement && event.target.matches('[data-schema-change-policy]')) {
    const form = event.target.form;
    const connection = form?.dataset.form === 'edit-connection'
      ? state.connections.find((entry) => entry.connectionId === form.dataset.id)
      : undefined;
    if (form && connection && discovery !== undefined) {
      for (const [index, property] of discovery.entries()) {
        if (connectionStreamSettings(connection, property, discovery) !== undefined) continue;
        const checkbox = form.querySelector<HTMLInputElement>(
          `[data-stream-selection][data-stream-index="${index}"]`,
        );
        if (checkbox) checkbox.checked = event.target.value === 'propagate_all';
      }
      updateConnectionSubmitState();
    }
  }
  if (event.target instanceof HTMLSelectElement && event.target.matches('[data-connector-choice]')) {
    const form = event.target.form;
    if (form) void updateActorSchemaForm(form);
  }
  if (event.target instanceof HTMLSelectElement
    && event.target.matches('[data-connection-source], [data-connection-destination]')) {
    discovery = undefined;
    renderDiscoveredStreams();
  }
});

document.addEventListener('input', (event) => {
  if (!(event.target instanceof HTMLInputElement)) return;
  if (event.target.matches('[name="builderStreamName"]')) {
    const form = event.target.closest<HTMLFormElement>('[data-form="declarative-definition"]');
    if (form) updateDeclarativeBuilderStreamRows(form);
  }
  if (event.target.matches('[name="builderPageSizeFieldName"], [name="builderPageSizeFieldPath"], [name="builderPageTokenFieldName"], [name="builderPageTokenFieldPath"]')) {
    const row = event.target.closest<HTMLElement>('[data-builder-stream-row]');
    const form = event.target.closest<HTMLFormElement>('[data-form="declarative-definition"]');
    if (row) updateDeclarativeBuilderStreamFields(row);
    if (form) updateDeclarativeBuilderControlState(form);
  }
  if (event.target.id === 'catalog-search') {
    state.catalogSearch = event.target.value;
    window.clearTimeout(catalogSearchTimer);
    catalogSearchTimer = window.setTimeout(() => void loadCatalog(), 250);
  }
});

let catalogSearchTimer: number | undefined;

document.addEventListener('submit', (event) => {
  if (!(event.target instanceof HTMLFormElement)) return;
  const form = event.target;
  const formType = form.dataset.form;
  if (!formType) return;
  event.preventDefault();
  if (formType === 'login') void submitLogin(form);
  else if (formType === 'create-workspace') void submitCreateWorkspace(form);
  else if (formType === 'save-notifications') void submitSaveNotifications(form);
  else if (formType === 'create-application') void submitCreateApplication(form);
  else if (formType === 'declarative-definition') void submitDeclarativeDefinition(form);
  else if (formType === 'create-actor') void submitCreateActor(form);
  else if (formType === 'edit-actor') void submitEditActor(form);
  else if (formType === 'create-connection') void submitCreateConnection(form);
  else if (formType === 'edit-connection') void submitEditConnection(form);
  else if (formType === 'edit-connection-tags') void submitEditConnectionTags(form);
  else if (formType === 'create-connection-job') void submitConnectionJob(form);
  else if (formType === 'save-tag') void submitSaveTag(form);
});

logoutButton.addEventListener('click', () => {
  clearApplicationSession();
  renderLogin('Your API session has ended. Sign in to continue.');
});

modal.addEventListener('close', () => {
  if (pendingOAuthFlow) cancelActorOAuth(pendingOAuthFlow);
});

modal.addEventListener('click', (event) => {
  if (event.target === modal) modal.close();
  if (event.target instanceof Element && event.target.closest('[data-modal-close]')) modal.close();
});


function relayActorOAuthCallback(): boolean {
  const callbackUrl = new URL(window.location.href);
  if (!callbackUrl.searchParams.has('airbyte_oauth_callback')) return false;
  const nonce = callbackUrl.searchParams.get('airbyte_oauth_callback') ?? '';
  const actorParameter = callbackUrl.searchParams.get('airbyte_oauth_actor');
  const role = actorParameter === null || actorParameter === 'source' ? 'source'
    : actorParameter === 'destination' ? 'destination' : undefined;
  const secretId = callbackUrl.searchParams.get('secret_id') ?? '';
  const error = callbackUrl.searchParams.get('error') ?? '';
  history.replaceState(null, '', callbackUrl.pathname);
  const actorName = role ?? 'actor';
  main.innerHTML = '<section class="empty-state"><div class="empty-icon">✓</div><h2>Authorization returned</h2><p>You can return to the workbench to finish connecting this ' + actorName + '.</p></section>';
  if (!role || !/^[0-9a-f-]{36}$/iu.test(nonce) || typeof BroadcastChannel === 'undefined') {
    main.innerHTML = '<section class="empty-state"><div class="empty-icon">!</div><h2>Authorization could not be relayed</h2><p>Return to the workbench and start the ' + actorName + ' authorization again.</p></section>';
    return true;
  }
  try {
    const channel = new BroadcastChannel('airbyte-' + role + '-oauth:' + nonce);
    channel.postMessage({
      type: 'airbyte-' + role + '-oauth-result',
      ...(secretId.length > 0 && secretId.length <= 2048 ? { secretId } : {}),
      ...(error.length > 0 && error.length <= 128 ? { error } : {}),
    });
    window.setTimeout(() => {
      channel.close();
      window.close();
    }, 150);
  } catch {
    main.innerHTML = '<section class="empty-state"><div class="empty-icon">!</div><h2>Authorization could not be relayed</h2><p>Return to the workbench and start the ' + role + ' authorization again.</p></section>';
  }
  return true;
}

if (!relayActorOAuthCallback()) {
  void connectApplication();
}
