export interface Principal {
  user_id: string;
  workspace_id: string;
  role_id: string;
  rbac_policy_version: string;
  allowed_tags: string[];
  is_owner: boolean;
  row_filters: Record<string, string[]>;
  can_approve_workspace_rules: boolean;
  ui_can_view_sql: boolean;
  allow_python_sandbox: boolean;
}

export interface UserRecord {
  user_id: string;
  email: string;
  display_name: string;
  is_active: boolean;
  created_at: string;
}

export interface DemoPreset {
  label: string;
  email?: string;
  password?: string;
  token?: string;
  workspace_id: string;
}

export interface TableColumnMeta {
  column_name: string;
  original_name: string;
  inferred_type: string;
  distinct_count: number;
}

export interface TableMeta {
  table_name: string;
  row_count: number;
  columns: TableColumnMeta[];
}

export interface WorkspaceStatus {
  workspace_id: string;
  active_snapshot_id: string | null;
  schema_hash: string | null;
  rbac_policy_version: string;
  tables: TableMeta[];
  principal: Principal;
}

export interface TablePreview {
  table_name: string;
  columns: string[];
  rows: (string | number | boolean | null)[][];
  total_rows: number;
}

export interface ConversationSummary {
  conversation_id: string;
  workspace_id: string;
  user_id: string;
  role_id: string;
  title: string;
  turn_count: number;
  last_question: string;
  created_at: string;
  updated_at: string;
}

export interface SavedTurn {
  turn_id: string;
  conversation_id: string;
  turn_index: number;
  question: string;
  as_of_date: string;
  status: string;
  answer_summary: string;
  resolved_period: string | null;
  tables_used: string[];
  verified_sql: string | null;
  trace_id: string | null;
  created_at: string;
}

export interface TypedAnswer {
  value_type: string;
  value: unknown;
  unit?: string | null;
  formatted?: string | null;
}

export interface ChartSpec {
  chart_type?: string;
  title?: string;
  x_label?: string;
  y_label?: string;
  data?: Record<string, unknown>[];
  series?: Record<string, unknown>[];
  x_key?: string;
  y_key?: string;
}

export interface AnalyticalFinding {
  title: string;
  detail: string;
  impact?: string;
  metrics?: { label: string; value: number; unit?: string | null }[];
}

export interface AnalyticalReport {
  executive_summary: string;
  findings?: AnalyticalFinding[];
  recommendations?: { action: string; rationale?: string; priority?: string }[];
  charts?: ChartSpec[];
  data_limitations?: string[];
}

export interface AgentResponse {
  trace_id: string;
  workspace_id: string;
  snapshot_id: string;
  conversation_id?: string | null;
  turn_id?: string | null;
  status: "answered" | "missing_data" | "clarification_required" | "abstained" | "technical_error";
  answer?: TypedAnswer | null;
  analysis?: AnalyticalReport | null;
  answer_text?: string | null;
  period?: { start_date?: string | null; end_date?: string | null; label?: string | null } | null;
  evidence?: {
    engine: string;
    code: string;
    tables_used: string[];
    row_count_scanned?: number | null;
  } | null;
  clarification?: {
    reason: string;
    options: string[];
    clarification_id?: string | null;
    allowed_scopes?: string[];
  } | null;
  missing_data_detail?: {
    reason: string;
    missing_fields?: string[];
    guardrail_code?: string | null;
  } | null;
  abstain_reason?: string | null;
  applied_rules?: string[];
}

export interface StreamStep {
  event_type: string;
  detail: string;
  timestamp_ms?: number;
}

export interface MemberRecord {
  workspace_id: string;
  user_id: string;
  email: string;
  display_name: string;
  role_id: string;
  is_owner: boolean;
  allowed_tags: string[];
  row_filters: Record<string, string[]>;
  can_approve_workspace_rules: boolean;
  ui_can_view_sql: boolean;
  allow_python_sandbox: boolean;
  created_at: string;
  updated_at: string;
}

export interface ColumnClassification {
  table_name: string;
  column_name: string;
  tags: string[];
  review_status: "unreviewed" | "approved";
}

export interface RolePolicy {
  role_id: string;
  is_owner: boolean;
  allowed_tags: string[];
  denied_tables: string[];
  denied_columns: Record<string, string[]>;
  row_filters: Record<string, string[]>;
}

export interface WorkspaceRBACPolicy {
  workspace_id: string;
  policy_version: string;
  classifications: ColumnClassification[];
  roles: RolePolicy[];
  approved_marts: unknown[];
}

export interface IngestJob {
  job_id: string;
  workspace_id: string;
  state: string;
  snapshot_id?: string | null;
  source_type?: string;
  source_label?: string;
  dq_status?: string | null;
  tables_count?: number | null;
  error_code?: string | null;
  error_message?: string | null;
  elapsed_seconds?: number | null;
  created_at: string;
  updated_at: string;
}

export interface SnapshotSummary {
  snapshot_id: string;
  publish_status: string;
  is_active: boolean;
  schema_hash: string;
  created_at: string;
  tables_count: number;
  dq_status?: string | null;
  rbac_policy_version?: string | null;
}

export interface ConnectorPublic {
  connector_id: string;
  workspace_id: string;
  name: string;
  kind: "google_sheets" | "kiotviet" | "sapo";
  config: Record<string, unknown>;
  sync_interval_minutes: number;
  ingest_mode: string;
  enabled: boolean;
  last_sync_at?: string | null;
  last_sync_status?: string | null;
  last_sync_job_id?: string | null;
  last_sync_error?: string | null;
  created_at: string;
}

export interface SystemStatus {
  version: string;
  storage_backend: string;
  catalog_backend: string;
  llm_endpoint: string;
  llm_model: string;
  async_queue_enabled: boolean;
  connectors_enabled: boolean;
  auth_enabled: boolean;
  workspace_id: string;
  role_id: string;
}

export interface DashboardPin {
  pin_id: string;
  workspace_id: string;
  created_by: string;
  title: string;
  question: string;
  verified_sql: string | null;
  chart_type: "kpi" | "bar" | "line" | "table";
  unit?: string | null;
  created_at: string;
  updated_at: string;
}

export interface DirectSQLResult {
  ok: boolean;
  blocked_by_rbac?: boolean;
  error?: string | null;
  columns: string[];
  rows: (string | number | boolean | null)[][];
  total_rows: number;
  truncated?: boolean;
  tables_used?: string[];
  elapsed_ms: number;
}

export interface DashboardPinExecuted {
  pin: DashboardPin;
  result: DirectSQLResult | null;
}

export interface WorkspaceProfile {
  workspace_id: string;
  profile_version: string;
  contract_version: number;
  schema_hash?: string | null;
  status: string;
  business_rules: string[];
  default_ranking_metric: string;
  exclude_cancelled_orders: boolean;
  exclude_returned_orders: boolean;
  timezone: string;
}

export interface TrustedAsset {
  asset_id: string;
  workspace_id: string;
  schema_hash: string;
  domain: string;
  question_pattern: string;
  verified_sql: string;
  verified_by: string;
  needs_reverification: boolean;
  required_tags: string[];
  rbac_policy_version: string;
}

export interface VqrDriftResult {
  asset_id: string;
  question_pattern: string;
  status: "ok" | "broken";
  error?: string | null;
}

export interface QuarantineTable {
  table_name: string;
  quarantined_rows: number;
  columns: string[];
  sample_rows: (string | null)[][];
}

export interface ApprovedMart {
  mart_name: string;
  sql: string;
  source_columns: [string, string][];
  description: string;
}

export interface AuditEvent {
  event_id: string;
  workspace_id: string;
  user_id: string;
  role_id: string;
  action: string;
  status: "ok" | "denied" | "error";
  summary: string;
  tables_used: string[];
  trace_id?: string | null;
  created_at: string;
}

export interface WatchdogInsight {
  insight_id: string;
  signal_type: string;
  severity: "high" | "medium" | "info";
  table_name: string;
  title: string;
  metric_summary: string;
  verified_sql?: string | null;
  chart_title: string;
  chart_type: "bar" | "line" | "table";
  chart_rows: { label: string; value: number }[];
  investigated: boolean;
  grounded_verified: boolean;
  root_cause_summary?: string | null;
  findings: { title: string; detail: string; impact?: string }[];
  recommendations: { priority?: string; action: string; rationale?: string }[];
  investigation_sql?: string | null;
  investigation_trace_id?: string | null;
  investigation_llm_calls: number;
  investigation_ms?: number | null;
}

export interface WatchdogRunReport {
  run_id: string;
  workspace_id: string;
  snapshot_id: string;
  role_id: string;
  mode: "scan_only" | "deep_investigate";
  signals_detected: number;
  signals_investigated: number;
  scan_ms: number;
  total_ms: number;
  insights: WatchdogInsight[];
  created_at: string;
}

export interface WorkspaceMonitor {
  monitor_id: string;
  workspace_id: string;
  created_by: string;
  name: string;
  condition_nl: string;
  check_sql: string;
  auto_investigate: boolean;
  enabled: boolean;
  last_run_at?: string | null;
  last_snapshot_id?: string | null;
  last_triggered: boolean;
  last_match_count: number;
  last_elapsed_ms?: number | null;
  last_columns: string[];
  last_sample_rows: unknown[][];
  last_error?: string | null;
  last_investigation_summary?: string | null;
  created_at: string;
}

export interface CompiledMonitorPreview {
  feasible: boolean;
  suggested_name: string;
  check_sql: string;
  reason: string;
  triggered: boolean;
  match_count: number;
  columns: string[];
  sample_rows: unknown[][];
  elapsed_ms: number;
}
