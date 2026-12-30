import type {
  AgentResponse,
  ApprovedMart,
  AuditEvent,
  CompiledMonitorPreview,
  ConnectorPublic,
  ConversationSummary,
  DashboardPin,
  DashboardPinExecuted,
  DemoPreset,
  DirectSQLResult,
  IngestJob,
  MemberRecord,
  Principal,
  QuarantineTable,
  SavedTurn,
  SnapshotSummary,
  StreamStep,
  SystemStatus,
  TablePreview,
  TrustedAsset,
  UserRecord,
  VqrDriftResult,
  WatchdogRunReport,
  WorkspaceMonitor,
  WorkspaceProfile,
  WorkspaceRBACPolicy,
  WorkspaceStatus,
} from "../types/api";

const TOKEN_STORAGE_KEY = "datamate_access_token";

export function getStoredToken(): string | null {
  return localStorage.getItem(TOKEN_STORAGE_KEY);
}

export function setStoredToken(token: string | null): void {
  if (token) {
    localStorage.setItem(TOKEN_STORAGE_KEY, token);
  } else {
    localStorage.removeItem(TOKEN_STORAGE_KEY);
  }
}

async function apiFetch<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getStoredToken();
  const headers = new Headers(init.headers || {});
  if (token && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${token}`);
  }
  if (!(init.body instanceof FormData) && init.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const resp = await fetch(path, { ...init, headers });
  if (!resp.ok) {
    let detail = `HTTP ${resp.status}`;
    try {
      const errJson = await resp.json();
      if (typeof errJson.detail === "string") detail = errJson.detail;
      else if (errJson.detail) detail = JSON.stringify(errJson.detail);
    } catch {
      const txt = await resp.text();
      if (txt) detail = txt.slice(0, 300);
    }
    throw new Error(detail);
  }
  return (await resp.json()) as T;
}

export const api = {
  getPresets: () =>
    apiFetch<{ presets: DemoPreset[]; default_as_of_date: string; auth_enabled: boolean }>("/v1/ui/presets"),

  register: (body: { email: string; password: string; display_name: string; workspace_name?: string }) =>
    apiFetch<{ access_token: string; user: UserRecord; workspace: { workspace_id: string; name: string }; principal: Principal }>(
      "/v1/auth/register",
      { method: "POST", body: JSON.stringify(body) }
    ),

  login: (body: { email: string; password: string; workspace_id?: string }) =>
    apiFetch<{ access_token: string; user: UserRecord; workspace_id: string; principal: Principal }>(
      "/v1/auth/login",
      { method: "POST", body: JSON.stringify(body) }
    ),

  logout: () => apiFetch<{ ok: boolean }>("/v1/auth/logout", { method: "POST" }),

  me: () => apiFetch<{ user: UserRecord | null; workspace_id: string; principal: Principal }>("/v1/auth/me"),

  systemStatus: () => apiFetch<SystemStatus>("/v1/system/status"),

  workspaceStatus: (wsId: string) => apiFetch<WorkspaceStatus>(`/v1/workspaces/${wsId}/status`),

  tablePreview: (wsId: string, tableName: string, limit = 25) =>
    apiFetch<TablePreview>(`/v1/workspaces/${wsId}/tables/${encodeURIComponent(tableName)}/preview?limit=${limit}`),

  listSnapshots: (wsId: string) =>
    apiFetch<{ active_snapshot_id: string | null; snapshots: SnapshotSummary[] }>(`/v1/workspaces/${wsId}/snapshots`),

  rollbackSnapshot: (wsId: string, targetSnapshotId?: string) =>
    apiFetch<{ active_snapshot_id: string }>(`/v1/workspaces/${wsId}/rollback`, {
      method: "POST",
      body: JSON.stringify({ target_snapshot_id: targetSnapshotId || null, reason: "ui_rollback" }),
    }),

  listConversations: (wsId: string) =>
    apiFetch<{ conversations: ConversationSummary[] }>(`/v1/workspaces/${wsId}/conversations`),

  getConversationTurns: (convId: string) =>
    apiFetch<{ conversation_id: string; turns: SavedTurn[] }>(`/v1/conversations/${convId}/turns`),

  deleteConversation: (convId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/conversations/${convId}`, { method: "DELETE" }),

  resumeClarification: (
    convId: string,
    body: { clarification_id: string; chosen_option: string; scope: "session_only" | "workspace_default" }
  ) =>
    apiFetch<{ response: AgentResponse; trace_id: string }>(`/v1/conversations/${convId}/clarify`, {
      method: "POST",
      body: JSON.stringify(body),
    }),

  submitFeedback: (
    convId: string,
    turnId: string,
    body: { rating: "up" | "down"; note?: string; promote_to_vqr?: boolean }
  ) =>
    apiFetch<{ feedback_id: string; promoted_vqr_asset_id?: string }>(
      `/v1/conversations/${convId}/turns/${turnId}/feedback`,
      { method: "POST", body: JSON.stringify(body) }
    ),

  uploadFilesAsync: (wsId: string, files: File[], ingestMode = "auto", confirmReduction = false) => {
    const fd = new FormData();
    files.forEach((f) => fd.append("files", f));
    fd.append("ingest_mode", ingestMode);
    fd.append("confirm_data_reduction", String(confirmReduction));
    fd.append("async_mode", "true");
    return apiFetch<{ job_id: string; state: string; source_label: string }>(`/v1/workspaces/${wsId}/ingest`, {
      method: "POST",
      body: fd,
    });
  },

  listJobs: (wsId: string) => apiFetch<{ jobs: IngestJob[] }>(`/v1/workspaces/${wsId}/jobs`),

  getJob: (wsId: string, jobId: string) => apiFetch<{ job: IngestJob }>(`/v1/workspaces/${wsId}/jobs/${jobId}`),

  listMembers: (wsId: string) => apiFetch<{ members: MemberRecord[] }>(`/v1/workspaces/${wsId}/members`),

  addMember: (
    wsId: string,
    body: {
      email: string;
      display_name: string;
      password: string;
      role_id: string;
      row_filters: Record<string, string[]>;
      ui_can_view_sql: boolean;
    }
  ) => apiFetch<{ member: MemberRecord }>(`/v1/workspaces/${wsId}/members`, { method: "POST", body: JSON.stringify(body) }),

  updateMember: (
    wsId: string,
    userId: string,
    body: Partial<{
      role_id: string;
      row_filters: Record<string, string[]>;
      ui_can_view_sql: boolean;
      allow_python_sandbox: boolean;
    }>
  ) =>
    apiFetch<{ member: MemberRecord }>(`/v1/workspaces/${wsId}/members/${userId}`, {
      method: "PATCH",
      body: JSON.stringify(body),
    }),

  deleteMember: (wsId: string, userId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/members/${userId}`, { method: "DELETE" }),

  getRbacPolicy: (wsId: string) =>
    apiFetch<{ workspace_id: string; active_snapshot_id: string | null; policy: WorkspaceRBACPolicy }>(
      `/v1/workspaces/${wsId}/rbac-policy`
    ),

  putRbacPolicy: (wsId: string, policy: WorkspaceRBACPolicy) =>
    apiFetch<{ rbac_policy_version: string; roles_materialized: string[] }>(
      `/v1/workspaces/${wsId}/rbac-policy`,
      { method: "PUT", body: JSON.stringify(policy) }
    ),

  listConnectors: (wsId: string) => apiFetch<{ connectors: ConnectorPublic[] }>(`/v1/workspaces/${wsId}/connectors`),

  createConnector: (
    wsId: string,
    body: {
      name: string;
      kind: "google_sheets" | "kiotviet" | "sapo";
      config: Record<string, unknown>;
      sync_interval_minutes: number;
    }
  ) =>
    apiFetch<{ connector: ConnectorPublic }>(`/v1/workspaces/${wsId}/connectors`, {
      method: "POST",
      body: JSON.stringify(body),
    }),

  deleteConnector: (wsId: string, connectorId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/connectors/${connectorId}`, { method: "DELETE" }),

  syncConnector: (wsId: string, connectorId: string) =>
    apiFetch<{ job_id: string; state: string; source_label: string }>(
      `/v1/workspaces/${wsId}/connectors/${connectorId}/sync`,
      { method: "POST" }
    ),

  // --- Package A: Dashboard Pins, Knowledge/VQR & Direct SQL ---

  listDashboardPins: (wsId: string, execute = true) =>
    apiFetch<{ active_snapshot_id?: string; pins: DashboardPinExecuted[] }>(
      `/v1/workspaces/${wsId}/dashboard/pins?execute=${execute ? "true" : "false"}`
    ),

  createDashboardPin: (
    wsId: string,
    body: { title: string; question: string; verified_sql: string; chart_type: "kpi" | "bar" | "line" | "table"; unit?: string }
  ) => apiFetch<{ pin: DashboardPin }>(`/v1/workspaces/${wsId}/dashboard/pins`, { method: "POST", body: JSON.stringify(body) }),

  deleteDashboardPin: (wsId: string, pinId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/dashboard/pins/${pinId}`, { method: "DELETE" }),

  getKnowledgeProfile: (wsId: string) =>
    apiFetch<{ profile: WorkspaceProfile }>(`/v1/workspaces/${wsId}/knowledge/profile`),

  putKnowledgeProfile: (
    wsId: string,
    body: {
      business_rules: string[];
      default_ranking_metric: string;
      exclude_cancelled_orders: boolean;
      exclude_returned_orders: boolean;
    }
  ) => apiFetch<{ profile: WorkspaceProfile }>(`/v1/workspaces/${wsId}/knowledge/profile`, { method: "PUT", body: JSON.stringify(body) }),

  listVqrAssets: (wsId: string) => apiFetch<{ assets: TrustedAsset[] }>(`/v1/workspaces/${wsId}/knowledge/vqr`),

  createVqrAsset: (
    wsId: string,
    body: { question_pattern: string; verified_sql: string; domain?: string; required_tags?: string[] }
  ) => apiFetch<{ asset: TrustedAsset }>(`/v1/workspaces/${wsId}/knowledge/vqr`, { method: "POST", body: JSON.stringify(body) }),

  deleteVqrAsset: (wsId: string, assetId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/knowledge/vqr/${assetId}`, { method: "DELETE" }),

  checkVqrDrift: (wsId: string) =>
    apiFetch<{ checked: number; passed: number; broken: number; results: VqrDriftResult[] }>(
      `/v1/workspaces/${wsId}/knowledge/vqr/check-drift`,
      { method: "POST" }
    ),

  executeDirectSql: (wsId: string, sql: string, maxRows = 100) =>
    apiFetch<DirectSQLResult>(`/v1/workspaces/${wsId}/sql/execute`, {
      method: "POST",
      body: JSON.stringify({ sql, max_rows: maxRows }),
    }),

  // --- Package B: Quarantine, Approved Marts & Audit Log ---

  getQuarantine: (wsId: string) =>
    apiFetch<{ active_snapshot_id: string | null; total_quarantined_rows: number; tables: QuarantineTable[] }>(
      `/v1/workspaces/${wsId}/quarantine`
    ),

  async downloadQuarantineCsv(wsId: string, tableName: string): Promise<void> {
    const token = getStoredToken();
    const resp = await fetch(`/v1/workspaces/${wsId}/quarantine/${encodeURIComponent(tableName)}/download`, {
      headers: token ? { Authorization: `Bearer ${token}` } : {},
    });
    if (!resp.ok) throw new Error(`Tải file quarantine thất bại (HTTP ${resp.status})`);
    const blob = await resp.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `quarantine_${tableName}.csv`;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  },

  listMarts: (wsId: string) =>
    apiFetch<{
      marts: ApprovedMart[];
      available_columns: { table_name: string; column_name: string; tags: string[]; review_status: string }[];
    }>(`/v1/workspaces/${wsId}/marts`),

  saveMart: (
    wsId: string,
    body: { mart_name: string; sql: string; source_columns: [string, string][]; description: string }
  ) =>
    apiFetch<{ mart: ApprovedMart; rbac_policy_version: string; roles_materialized: string[] }>(
      `/v1/workspaces/${wsId}/marts`,
      { method: "POST", body: JSON.stringify(body) }
    ),

  deleteMart: (wsId: string, martName: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/marts/${encodeURIComponent(martName)}`, { method: "DELETE" }),

  listAuditLogs: (wsId: string, action?: string) =>
    apiFetch<{ events: AuditEvent[] }>(
      `/v1/workspaces/${wsId}/audit-logs?limit=120${action ? `&action=${encodeURIComponent(action)}` : ""}`
    ),

  getLatestInsights: (wsId: string) =>
    apiFetch<{ report: WatchdogRunReport | null }>(`/v1/workspaces/${wsId}/insights`),

  runWatchdogInsights: (
    wsId: string,
    body: { mode: "scan_only" | "deep_investigate"; max_signals?: number; max_investigations?: number }
  ) =>
    apiFetch<{ report: WatchdogRunReport }>(`/v1/workspaces/${wsId}/insights/run`, {
      method: "POST",
      body: JSON.stringify(body),
    }),

  listMonitors: (wsId: string) => apiFetch<{ monitors: WorkspaceMonitor[] }>(`/v1/workspaces/${wsId}/monitors`),

  compileMonitor: (wsId: string, conditionNl: string) =>
    apiFetch<CompiledMonitorPreview>(`/v1/workspaces/${wsId}/monitors/compile`, {
      method: "POST",
      body: JSON.stringify({ condition_nl: conditionNl }),
    }),

  createMonitor: (
    wsId: string,
    body: { name: string; condition_nl: string; check_sql?: string; auto_investigate?: boolean }
  ) => apiFetch<{ monitor: WorkspaceMonitor }>(`/v1/workspaces/${wsId}/monitors`, { method: "POST", body: JSON.stringify(body) }),

  runMonitor: (wsId: string, monitorId: string, investigate = false) =>
    apiFetch<{ monitor: WorkspaceMonitor }>(`/v1/workspaces/${wsId}/monitors/${monitorId}/run`, {
      method: "POST",
      body: JSON.stringify({ investigate }),
    }),

  deleteMonitor: (wsId: string, monitorId: string) =>
    apiFetch<{ deleted: boolean }>(`/v1/workspaces/${wsId}/monitors/${monitorId}`, { method: "DELETE" }),

  async streamQuery(
    wsId: string,
    body: { question: string; as_of_date?: string; conversation_id?: string | null },
    callbacks: {
      onStep: (step: StreamStep) => void;
      onResponse: (resp: AgentResponse) => void;
      onError: (msg: string) => void;
    }
  ): Promise<void> {
    const token = getStoredToken();
    const resp = await fetch(`/v1/workspaces/${wsId}/query/stream`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify(body),
    });
    if (!resp.ok || !resp.body) {
      callbacks.onError(`Lỗi truy vấn (HTTP ${resp.status})`);
      return;
    }
    const reader = resp.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let currentEvent = "message";

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n");
      buffer = lines.pop() ?? "";
      for (const rawLine of lines) {
        const line = rawLine.trimEnd();
        if (line.startsWith("event:")) {
          currentEvent = line.slice(6).trim();
        } else if (line.startsWith("data:")) {
          const rawData = line.slice(5).trim();
          if (!rawData) continue;
          try {
            const parsed = JSON.parse(rawData);
            if (currentEvent === "response") {
              callbacks.onResponse(parsed as AgentResponse);
            } else if (currentEvent === "error") {
              callbacks.onError(String(parsed.error || "Lỗi thực thi truy vấn"));
            } else {
              const d = parsed.data || {};
              const detail =
                d.message ||
                (d.tool ? `${currentEvent === "tool_start" ? "Đang gọi" : "Xong"} ${d.tool}` : currentEvent);
              callbacks.onStep({
                event_type: currentEvent,
                detail: String(detail),
                timestamp_ms: parsed.timestamp_ms,
              });
            }
          } catch {
            // ignore non-JSON SSE comments
          }
        }
      }
    }
  },
};
