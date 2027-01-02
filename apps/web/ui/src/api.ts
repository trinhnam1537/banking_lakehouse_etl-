// Gọi API: mọi lỗi thành một câu tiếng Việt; 401 đưa về màn đăng nhập.

export type Mode = "platform" | "staff" | "customer";
export type Me = {
  id: string; name: string; mode: Mode; client_id?: string; data_platform: boolean; can_approve: boolean; signed_in: boolean; release: string;
  ai_left: number; ai_limit: number; products: { code: string; label: string }[];
};
export type Home = { month: string; clients?: number; recommendations?: number; published: string; model_version?: string };
export type Card = { client_id: string; name?: string; account_no?: string; region?: string; district?: string; opened?: string };
export type Month = { month: string; balance: number | null; inflow: number | null; outflow: number | null };
export type Customer = Card & {
  month: string; age: string; gender: string; tenure_months: string; balance: number | null; owned: string[]; history: Month[];
};
export type Offer = {
  rank?: number; product: string; label: string; p?: number; headline?: string; pitch?: string; text?: string; rec_uid?: string;
  reasons?: { type: string; text: string }[];
};
export type Feedback = { event: EventType; label: string; date: string; days: number };
export type Reco = {
  client_id: string; known: boolean; holdout: boolean; scored_month: string; model_version: string; items: Offer[];
  fallback: Offer | null; blocked: { product: string; label: string; text: string }[]; feedback: Record<string, Feedback>; customer: Card;
};
export type EventType = "impression" | "click" | "accept" | "dismiss";
export type DemoClient = { client_id: string; name?: string | null };
export type DemoOffer = { product: string; label: string; headline?: string | null; reasons: string[]; accepted: boolean };
export type DemoOffers = { client_id: string; name?: string | null; offers: DemoOffer[] };
export type Reports = { offline: string | null; drift: string | null };
export type GraphRow = { kind: string; item_class: string; item_label: string; valid_from?: string; valid_to?: string; detail?: string; source_dataset?: string };
export type Campaign = {
  label: string; currency: string; available: number; holdout: number; cooldown: number; expected: number; lift: number | null;
  value: number; roi: number | null; selected: number; rows: (Card & { p: number; expected_value: number; month: string })[];
};
export type Match = { customer: string; matched: string; confidence: number; basis: string; source: string; customer_uid: string; matched_uid: string };
export type Rule = {
  rule: string; label: string; level: string; severity: string; n: number; n_fraud: number; tp: number; fp: number; fn: number;
  precision: number | null; recall: number | null; eval_from: string; eval_to: string;
};
export type Fraud = { summary: Rule[]; daily: { date: string; rule: string; label: string; precision: number | null; recall: number | null }[] };
export type AmlAlert = {
  id: string; rule: string; rule_label: string; severity: "high" | "medium"; from: string; to: string; account: string; counterpart: string | null;
  score: number | null; score_text: string; n_txn: number | null; n_edges: number | null; first: string | null; last: string | null;
  currencies: string; n_laundering: number | null; typologies: string[];
};
export type AmlAlerts = { ready: boolean; rows: AmlAlert[]; rules: Record<string, string>; labels: Record<string, string>; counts: { rule: string; label: string; severity: string; n: number; last: string }[] };
export type AmlTxn = { id: string; ts: string; from: string; to: string; amount: number | null; currency: string; format: string; laundering: boolean };
export type AmlAccount = { id: string; main: boolean; bank?: string; entity?: string; entity_id?: string; type?: string };
export type AmlCase = AmlAlert & { rule_help: string; transactions: AmlTxn[]; accounts: AmlAccount[] };
export type AmlEval = {
  rule: string; label: string; severity: string; n: number; n_laundering: number; tp: number; fp: number; fn: number; precision: number | null;
  recall: number | null; f1: number | null; alert_rate: number; n_alerts: number; eval_from: string; eval_to: string;
  window_days: number; fan_min: number; sg_min: number; hub_max: number;
};
export type SantanderEval = {
  model_version: string; test_months: string[]; n_test: number; buyers: number; mean_eligible: number | null; mean_positive: number | null;
  random_hit1: number | null; baseline: string; vs_baseline: Record<string, { diff: number | null; lo: number | null; hi: number | null }>;
  ranking: { key: string; model: string; note: string; champion: boolean; hit1: number | null; map3: number | null; recall3: number | null; map7: number | null; map7_all: number | null }[];
  products: { code: string; label: string; positives: number; rate: number | null; auc: number | null; lift1: number | null; recall5: number | null; ece_before: number | null; ece_after: number | null; reliable: boolean }[];
  campaign: { code: string; label: string; contacts: number; conversions: number; random: number | null; lift: number | null }[];
  segments: { dimension: string; segment: string; rows: number; hit1: number | null; map3: number | null }[];
  importance: { feature: string; share: number }[];
};
export type Santander = {
  ready: boolean; eval: SantanderEval | null; data_error: string | null;
  months: { month: string; clients: number | null; buyers: number | null; added: number | null }[];
  added: { code: string; label: string; added: number | null }[];
};
export type Run = {
  run_id: string; status: string; status_label: string; updated: string | null; champion?: string; candidate?: string; version?: string;
  by?: string; scored?: { version: string; month: string; clients: number };
  data: { month?: string; clients?: number; prev_clients?: number; errors: string[] };
  checks: { key: string; label: string; ok: boolean }[]; map3: { diff: number; low: number; high: number } | null;
  report?: string | null; ready?: boolean;
};
export type Version = { version: string; serving: boolean; can_return: boolean; trained_at: string; rows?: number; hit1?: number; map3?: number };
export type Execution = { name: string; status: string; started: string; stopped: string | null };
export type Overview = { champion: string | null; runs: Run[]; versions: Version[]; executions: Execution[]; busy: Execution | null; pending: Run[] };
export type Online = {
  rows: { variant: string; product: string; impression: number; click: number; accept: number; dismiss: number }[];
  test: { control: number; treatment: number; p_value: number; split_ok: boolean } | null;
};

// ---------------------------------------------------------------- Dữ liệu (danh mục + SQL)
export type Column = { name: string; type: string; partition?: boolean };
export type Catalog = { role: string; databases: { database: string; description: string; layer?: string; layer_label?: string; tables: { name: string; columns: Column[]; updated: string; format: string | null }[] }[] };
export type Cell = string | number | boolean | null;
export type ChResult = { state: "SUCCEEDED" | "FAILED"; error?: string; columns?: { name: string; type: string }[]; rows?: Cell[][]; truncated?: boolean; total_ms: number; limit_added?: boolean; sql: string };
export type ChSchema = { engine: "clickhouse"; databases: { database: string; tables: { name: string; engine: string; rows: number | null; bytes: number | null; sorting_key: string | null; comment: string | null; columns: { name: string; type: string; partition: boolean; key: boolean }[] }[] }[] };
export type QueryState = {
  qid: string; sql: string; state: "QUEUED" | "RUNNING" | "SUCCEEDED" | "FAILED" | "CANCELLED"; statement_type: string | null;
  error: string | null; scanned_bytes: number; engine_ms: number | null; queue_ms: number | null; total_ms: number | null;
  usd: number | null; seconds: number; columns?: { name: string; type: string }[]; rows?: Cell[][]; next?: string | null;
};

// ---------------------------------------------------------------- Giám sát nền tảng
// Link của một job / lần chạy: Workspace trong app, YAML trên GitHub, các trang AWS Console (mở qua /api/ws/console)
export type MonLinks = {
  workspace: string; yaml?: string; yaml_edit?: string; ddb_config?: string; ddb_log?: string;
  glue_job?: string; glue_run?: string; logs?: string; sfn?: string;
};
export type MonRun = {
  run_id: string; status: string; started_at: string | null; ended_at: string | null; seconds: number | null; records: number | null;
  error: string; glue_job: string | null; glue_run_id: string | null; execution_arn: string | null; trigger: string | null; by: string | null;
  job_id: string; layer: string; layer_label: string; name: string; links: MonLinks; quality?: Quality | null;
};
/** Kết quả kiểm chất lượng một lần chạy silver (job_log RUN#.metrics). */
export type Quality = {
  rows_in: number; rows_out: number; duplicate_keys: number; cast_errors: Record<string, number>; null_violations: Record<string, number>;
  warnings: string[]; written: Record<string, number>; issues: number;
};
export type Flag = { kind: string; text: string; hint?: string };
export type JobHealth = {
  id: string; layer: string; layer_label: string; name: string; kind: string; schedule: string | null; schedule_on: boolean;
  paused: boolean; paused_by: string | null; target: string | null; max_age_hours: number | null; always: boolean;
  runs: number; ok: number; failed: number; rate: number | null; last: MonRun | null; last_status: string | null; streak: number;
  fail_since: string | null; last_error: string; last_ok_at: string | null; hours_since_ok: number | null;
  running: boolean; stuck: boolean; stuck_minutes: number; p50_s: number | null; p95_s: number | null; records_median: number | null;
  flags: Flag[]; timeline: string[]; durations: (number | null)[]; links: MonLinks;
};
export type Incident = {
  kind: "failed" | "stuck" | "stale" | "backlog" | "nodata"; level: "bad" | "warn"; label: string; job_id: string; name: string;
  layer: string; since: string | null; hours: number | null; streak: number | null; detail: string; links: MonLinks;
  can_run?: boolean; can_stop?: boolean; run_id?: string;
};
export type RateWin = { runs: number; failed: number; rate: number | null };
export type Kpi = { day: RateWin; prev_day: RateWin; week: RateWin; prev_week: RateWin; running: number; failing: number; jobs: number; idle: number };
export type LayerState = { layer: string; label: string; jobs: number; ok: number; failing: number; running: number; idle: number; last_ok_at: string | null };
export type FreshSummary = { tracked: number; late: number; ok_share: number | null; off: number; none: number };
export type Machine = { name: string; state: string; type: string; id: string; since: string; spot: boolean };
export type Alarm = { name: string; state: string; since: string };
export type MonOverview = {
  kpi: Kpi; incidents: Incident[]; alerts_ok: boolean; layers: LayerState[]; daily: { day: string; ok: number; failed: number; rate: number | null }[];
  freshness: FreshSummary; cost: { month: string | null; spent: number; forecast: number | null; budget: number } | null;
  machines: Machine[] | null; alarms: Alarm[] | null; reco_api: boolean | null; now: string;
};
export type ErrGroup = {
  signature: string; sample: string; count: number; jobs: string[]; first: string | null; last: string | null;
  last_run: { job_id: string; run_id: string; links: MonLinks };
};
export type MonRuns = { days: number; health: JobHealth[]; runs: MonRun[]; total_runs: number; errors: ErrGroup[]; summary: Kpi };
export type FreshRow = {
  id: string; name: string; layer: string; layer_label: string; dataset: string | null; target: string | null; last_ok_at: string | null;
  hours_since_ok: number | null; max_age_hours: number | null; left_hours: number | null; state: "late" | "ok" | "off" | "none";
  schedule: string | null; schedule_on: boolean; paused: boolean; downstream: string[]; links: MonLinks;
};
export type TableHealth = {
  db: string; table: string; rows: number | null; rows_delta: number | null; files: number; size_mb: number; snapshots: number | null;
  last_write: string | null; flags: Flag[]; maintenance: string | null;
};
export type MonFresh = { rows: FreshRow[]; summary: FreshSummary; backlog: Incident[]; alerts_ok: boolean; tables: TableHealth[] | null };
export type Streaming = {
  state: "flowing" | "idle" | "off"; machine: { state: string; type: string; spot: boolean } | null; minutes_since_batch: number | null;
  hourly: { hour: string; records: number; batches: number; failed: number }[]; jobs: JobHealth[]; runs?: MonRun[]; records_24h: number; incidents: Incident[];
  stage: StageJob[];
};
export type StageJob = {
  id: string; label: string; target: string; unit: string; status: string | null; last_at: string | null; minutes_ago: number | null;
  records_24h: number; runs_24h: number; failed_24h: number; lag_seconds: number | null; err: string | null; state: "ok" | "bad" | "off";
};
export type Tip = { level: "bad" | "warn" | "info"; text: string; hint: string };
export type MonCost = {
  month: string | null; spent: number; forecast: number | null; budget: number; months: { month: string; usd: number | null }[];
  components: { component: string; usd: number }[]; components_top: string[]; daily_stacked: Record<string, number | string>[];
  spike: { day: string; usd: number; avg7: number; ratio: number } | null;
  resources: { component: string; service: string; usage_type: string; resource: string; usd: number; running: boolean | null }[];
  jobs: { layer: string; entry: string; runs: number; usd: number; usd_per_run: number; p50_s: number | null; dpu_hours: number | null }[];
  failed: { runs: number; usd: number; dpu_hours: number }; tips: Tip[];
  groups: CostGroup[]; group_top: string[]; group_daily: Record<string, number | string>[]; glue_usd: number;
  streams: StreamCost;
};
export type CostGroup = {
  group: string; usd: number; runs: number; records: number; jobs: number; src: number; slv: number;
  usd_per_run: number | null; usd_per_m_records: number | null; share: number | null;
};
export type StreamTile = {
  id: string; label: string; unit: string; kind: "job" | "shared"; cpu: number | null; usd_day: number | null;
  records: number | null; usd_per_m_records: number | null; estimated?: boolean;
};
export type StreamCost = {
  tiles: StreamTile[]; usd_day: number | null; measured_at: string | null; window_s: number | null; measuring?: boolean;
  other: { cpu: number; usd_day: number | null } | null; idle: { cpu: number; usd_day: number | null } | null;
};
export type SparkRow = {
  job: string; entry: string; runs: number | null; workers: number | null; worker_type: string | null; cpu_avg: number | null;
  heap_max: number | null; tasks_failed: number | null; seconds: number | null; read_gb: number | null; write_gb: number | null;
  verdict: string; trend: number | null; slower: boolean; series: { day: string; p50_s: number | null }[]; usd: number | null; dpu_hours: number | null;
};
export type MonSpark = { rows: SparkRow[]; summary: { jobs: number; slower: number; under: number; over: number } };

// ---------------------------------------------------------------- Chế độ khách
export type MyAccount = {
  accounts: Record<string, string>[]; transactions: Record<string, string>[]; loans: Record<string, string>[];
  balance: { month: string; end_balance: number | null; net: number | null }[];
};

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

async function fail(r: Response): Promise<never> {
  let detail: unknown;
  try { detail = (await r.json()).detail; } catch { /* không phải JSON (CloudFront trả trang lỗi) */ }
  const text = typeof detail === "string" ? detail
    : r.status === 422 ? "Thông tin nhập chưa đúng. Hãy kiểm tra lại."
    : r.status >= 502 ? "Máy chủ đang tắt hoặc đang cập nhật. Hãy thử lại sau ít phút." : `Có lỗi (${r.status}).`;
  throw new ApiError(r.status, text);
}

async function send(path: string, init?: RequestInit): Promise<Response> {
  let r: Response;
  try { r = await fetch(path, { credentials: "same-origin", ...init }); }
  catch (e) {
    if ((e as Error).name === "AbortError") throw e;
    throw new ApiError(0, "Không nối được tới máy chủ. Hãy kiểm tra mạng.");
  }
  return r.ok ? r : fail(r);
}

export const get = async <T,>(path: string): Promise<T> => (await send(path)).json();
export const post = async <T,>(path: string, body?: unknown): Promise<T> =>
  (await send(path, { method: "POST", headers: { "content-type": "application/json", "x-fingraph": "1" }, body: JSON.stringify(body ?? {}) })).json();

// ---------------------------------------------------------------- trợ lý: SSE qua fetch (EventSource không gửi được POST)
export type Source = { id: string; text: string; tool: string; source: string };
export type AiEvent =
  | { type: "text"; text: string } | { type: "tool"; name: string; label: string } | { type: "reset" }
  | { type: "done"; text: string; grounded: boolean; turns: number; sources: Source[] } | { type: "error"; text: string };

/** Cắt luồng SSE thành sự kiện; phần dở dang trả lại để ghép với gói sau. Dòng ":" là nhịp giữ kết nối. */
export function parseSse(buffer: string): { events: AiEvent[]; rest: string } {
  const parts = buffer.split("\n\n");
  const rest = parts.pop() ?? "";
  return { events: parts.filter((p) => p.startsWith("data: ")).map((p) => JSON.parse(p.slice(6))), rest };
}

export async function ask(question: string, on: (e: AiEvent) => void, signal: AbortSignal, path = "/api/assistant"): Promise<void> {
  const r = await send(path, {
    method: "POST", headers: { "content-type": "application/json", "x-fingraph": "1" }, body: JSON.stringify({ question }), signal,
  });
  const reader = r.body!.getReader(), dec = new TextDecoder();
  let buf = "", ended = false;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    const out = parseSse(buf + dec.decode(value, { stream: true }));
    buf = out.rest;
    for (const e of out.events) { ended ||= e.type === "done" || e.type === "error"; on(e); }
  }
  if (!ended) throw new ApiError(0, "Kết nối bị ngắt giữa chừng. Hãy hỏi lại.");
}

export type AuditRow = { ts: string; user: string; action: string; sensitive: boolean; detail: Record<string, unknown> };
export type Audit = {
  total: number; people: number; sensitive: number; by_action: { action: string; n: number }[];
  by_user: { user: string; events: number; sensitive: number; last: string; actions: Record<string, number> }[]; rows: AuditRow[];
};

// ---------------------------------------------------------------- Workspace (data-platform): job, entry, streaming, truy cập AWS
export type WsRun = {
  run_id: string; status: string | null; started_at: string | null; ended_at: string | null; seconds: number | null; records: number | null;
  error: string; glue_job: string | null; glue_run_id: string | null; execution_arn: string | null; trigger: string | null; by: string | null;
  workers?: number; worker_type?: string; dpu_seconds?: number | null; quality?: Quality | null;
  manifest?: string | null; parent?: { job_id: string; run_id: string } | null;
};
export type WsPaths = { landing: string | null; manifests: string | null; silver_table: string | null; silver: string | null; manifest?: string | null };
export type WsFlowStep = { name: string; kind: string; started_at: string | null; ended_at: string | null; seconds: number | null; status: string; error: string | null };
export type WsExecution = { arn: string; name: string; status: string; started_at: string | null; ended_at: string | null; error: string | null; console: string; steps: WsFlowStep[] };
export type WsChild = { job_id: string; run_id: string; status: string | null; requested_at: string | null; execution_arn: string | null; console: string | null };
export type WsRunFlow = { execution: WsExecution | null; children: WsChild[]; parent: { job_id: string; run_id: string } | null; paths?: WsPaths; note: string | null };
export type WsJob = {
  id: string; layer: "src" | "slv" | "xfm"; layer_label: string; name: string; enabled: boolean; kind: string; owner: string; description: string;
  schedule: string | null; schedule_on: boolean; paused: boolean; paused_by: string | null; paused_at: string | null; target: string | null;
  last: WsRun | null; running: boolean; recent: (string | null)[];
};
export type WsJobs = { jobs: WsJob[]; layers: Record<string, string>; summary: { jobs: number; enabled: number; scheduled: number; paused: number; running: number; failing: number } };
export type WsConfig = {
  layer: "src" | "slv"; name: string; yaml: string; sha: string | null; path: string | null; origin: "main" | "hotfix";
  hotfix_by: string | null; hotfix_at: string | null; main_yaml: string | null; main_sha: string | null; differs: boolean;
  diff_main: string[]; github_edit: string | null;
};
export type WsConfigCheck = { ok: boolean; sha: string; changed: boolean; warnings: string[]; diff: string[] };
export type WsJobDetail = Omit<WsJob, "last" | "recent" | "running"> & {
  glue_job?: string; paused_reason?: string | null; config_sha?: string; config: Record<string, unknown> | null; yaml: string | null; runs: WsRun[];
  quality_trend?: QualityTrend | null; dataset?: string | null; paths?: WsPaths;
};
export type QualityPoint = { started_at: string | null; run_id: string; rows_in: number; rows_out: number; dup_permille: number; cast_permille: number; null_permille: number; issues: number };
export type QualityTrend = { points: QualityPoint[]; flags: string[] };
export type LineageNode = { id: string; kind: "src" | "slv" | "table" | "transform" | "app"; label: string; level?: number; layer?: string; entry?: string; job?: string | null; path?: string; enabled?: boolean };
export type LineageLink = { label: string; href: string; kind: "app" | "aws" | "git" };
export type LineageEdge = {
  from: string; to: string; step: "s2r" | "r2s" | "s2g" | "g2p" | "s2o" | "reco" | "app"; step_label: string;
  job: { id: string | null; label: string; runner: string; glue_job: string | null; detail: string | null } | null;
  config: { table?: string; key?: string; path?: string | null; schedule?: string | null; enabled?: boolean; paused?: boolean; args?: string | null; mapping?: string } | null;
  code: string | null; links: LineageLink[];
  last_run?: { run_id: string | null; status: string | null; started_at: string | null; glue_job: string | null; glue_run_id: string | null };
};
export type Lineage = { center?: string; nodes: LineageNode[]; edges: LineageEdge[] };
export type BackfillPlan = {
  entry: string; dataset: string; target: string; writer: string; from: string; to: string; mode: string; manifests_total: number; todo: number; runs: number;
  records: number; missing: number; scd2: boolean; items: { created_at: string; records: number; silver: string | null; manifest: string; missing: boolean }[];
  recent: BackfillRun[];
};
export type BackfillRun = {
  id: string; entry: string; from: string; to: string; by: string; state: "running" | "cancelling" | "done" | "failed" | "cancelled"; started_at: string; ended_at: string | null;
  total: number; steps: { n: number; manifest: string; records: number; status: string; run_id: string | null }[]; log: string | null; error: string | null;
  before: Record<string, unknown> | null; after: Record<string, unknown> | null;
};
export type WsLogs = { glue_run_id: string | null; stream: string; group?: string | null; lines: { ts: string; text: string }[]; note: string | null };
export type WsEntry = {
  id: string; layer: "src" | "slv"; layer_label: string; name: string; enabled: boolean; kind: string; owner: string; description: string;
  dataset: string | null; target: string | null; schedule: string | null; paused: boolean; domain: string; upstream: string[]; downstream: string[];
};
export type WsEntries = { entries: WsEntry[]; domains: string[]; summary: { src: number; slv: number; disabled: number; orphans: number } };
export type WsStreaming = { machine: { id: string; state: string; type: string; spot: boolean; since: string } | null; grafana: string; console: string; actions: string[] };
export type WsCommand = { status: string; done: boolean; output: string; error: string };
export type CkRow = { key: string; watermarks: Record<string, string>; run_id: string | null; updated_at: string | null; status: string | null; by: string | null; action: string | null; previous?: Record<string, string> | null };
export type WsCheckpoint = {
  spec: { job_name: string; type: "offset" | "timestamp" | "int" | "string"; single: boolean; runner: "orchestrator" | "kafka-machine"; units: string[]; topic: string | null; note: string; mode: string; column?: string | null };
  latest: CkRow | null; history: CkRow[]; blocked: string | null; paused: boolean;
};
export type CkAt = { at: string; found: Record<string, number | null>; watermarks: Record<string, string>; current: Record<string, string> };
export type StreamUnit = { unit: string; label: string; enabled: string; active: string; on: boolean; kind: "timer" | "service"; since: string | null };
export type WsStreamState = { available: false; machine_state: string | null } | {
  available: true; as_of: string; flag: boolean | null; flag_since: string | null; units: StreamUnit[];
  containers: { name: string; state: string; status: string; on: boolean }[]; groups: { group: string; state: string | null; lag: number | null }[];
  clickhouse: { available: boolean; ingest_on: boolean | null; error: string | null; tables: { name: string; engine: string; rows: number | null; bytes: number | null }[];
    events: { last_event_ts: string | null; last_ingested_at: string | null; rows_5m: number | null; rows_1h: number | null; p95_latency_ms: number | null } | null;
    alerts_24h: { rule: string; severity: string; count: number | null; last_at: string }[];
    recent: { created_at: string; rule: string; severity: string; card: string; amt: number | null; merchant: string }[] };
};
export type WsAccess = {
  user: string; source_identity: string; role: string | null; profile: string | null; signed_in_at: number | null; stepup_left: number;
  stepup_minutes: number; can_operate: boolean; policies: Record<"read" | "operator" | "console" | "status", { Statement: { Action: string | string[]; Resource?: string | string[] }[] }>;
};

// ---------------------------------------------------------------- Dữ liệu: chi tiết bảng (Catalog Explorer)
export type Grant = { principal: string; label: string; permissions: string[]; hidden: string[]; only: string[] | null };
export type Snapshot = {
  committed_at: string; snapshot_id: string; operation: string; added_records: number | null; deleted_records: number | null;
  total_records: number | null; data_files: number | null; files_size: number | null;
};
export type TableDetail = {
  database: string; table: string; columns: Column[] & { comment?: string }[]; location: string | null; format: string | null; kind: string | null;
  owner: string | null; created: string; updated: string; description: string; properties: Record<string, string>; iceberg: boolean;
  view_sql: string | null; grants: Grant[] | null; snapshots: Snapshot[] | null; writers: { id: string; name: string; layer: string }[] | null;
  grants_error?: string; snapshots_error?: string; writers_error?: string;
};

// ---------------------------------------------------------------- Trung tâm báo cáo
export type ReportItem = { id: string; category: string; name: string; group: string; source: "image" | "s3"; size: number | null; modified: string | null; kind: "md" | "json" | "csv" };
export type ReportCatalog = { categories: { name: string; count: number; items: ReportItem[] }[]; total: number };
export type ReportDoc = ReportItem & { text: string };

// Job streaming (apps/web/streamjobs.py)
export type StmStatus = { on: boolean; state: string; units: StreamUnit[]; lag: number | null };
export type StmJobRow = StmStatus & { id: string; label: string; kind: "service" | "timer" | "clickhouse"; summary: string; source_job: string | null };
export type WsStmJobs = { machine_state: string | null; jobs: StmJobRow[] };
export type StmConfig = { path: string; main_yaml: string; main_sha: string; origin: "main" | "hotfix"; sha: string; note: string | null; yaml: string;
  hotfix: { by: string | null; at: string | null; base_sha: string | null; stale: boolean } | null; applies: string };
export type StmRun = { run_id: string; status: string; started_at: string | null; ended_at: string | null; seconds: number | null; read: number | null;
  written: number | null; batches: number | null; error: string | null; watermarks: Record<string, string>; metrics: Record<string, unknown>; release: string | null };
export type WsStmJob = { id: string; label: string; kind: StmJobRow["kind"]; summary: string; unit: string | null; service: string | null;
  flow: { kind: string; label: string }[]; topic: string | null; group: string | null; actions: string[]; checkpoint: "seek" | "ckpt" | "group" | null;
  source_job: string | null; log_job: string | null; sql: string | null; status: StmStatus; runs: StmRun[]; offsets: Record<string, string> | null;
  seek: { offsets?: Record<string, number>; timestamp_ms?: number; by?: string; at?: string; applied_at?: string } | null;
  config: StmConfig | null; machine_state: string | null };

// Flow bên trong một job (apps/web/lineage.py job_flow)
export type FlowLink = { label: string; job?: string | null; table?: string; sql?: string; path?: string; detail?: string };
export type FlowStep = { kind: string; title: string; lines?: string[]; links?: FlowLink[]; tab?: string | null; query?: string | null };
export type JobFlow = { layer: string; name: string; steps: FlowStep[] };
