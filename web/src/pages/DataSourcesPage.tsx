import React, { useEffect, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  Download,
  FileSpreadsheet,
  History,
  Layers,
  Link2,
  RefreshCw,
  RotateCcw,
  Store,
  Table2,
  Trash2,
  Upload,
  XCircle,
} from "lucide-react";
import { api } from "../api/client";
import type {
  ApprovedMart,
  ConnectorPublic,
  IngestJob,
  Principal,
  QuarantineTable,
  SnapshotSummary,
  TablePreview,
  WorkspaceStatus,
} from "../types/api";

interface DataSourcesPageProps {
  workspaceId: string;
  principal: Principal;
  wsStatus: WorkspaceStatus | null;
  onDataUpdated: () => void;
}

type SubView = "tables" | "upload" | "connectors" | "jobs" | "quarantine" | "marts";

export const DataSourcesPage: React.FC<DataSourcesPageProps> = ({
  workspaceId,
  principal,
  wsStatus,
  onDataUpdated,
}) => {
  const [subView, setSubView] = useState<SubView>("tables");
  const [selectedTable, setSelectedTable] = useState<string | null>(null);
  const [preview, setPreview] = useState<TablePreview | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);

  // Upload state
  const [files, setFiles] = useState<File[]>([]);
  const [ingestMode, setIngestMode] = useState("auto");
  const [confirmReduction, setConfirmReduction] = useState(false);
  const [uploading, setUploading] = useState(false);

  // Connectors state
  const [connectors, setConnectors] = useState<ConnectorPublic[]>([]);
  const [connKind, setConnKind] = useState<"google_sheets" | "kiotviet" | "sapo">("google_sheets");
  const [connName, setConnName] = useState("");
  const [connInterval, setConnInterval] = useState(60);
  const [gsUrl, setGsUrl] = useState("");
  const [gsFormat, setGsFormat] = useState<"xlsx" | "csv">("xlsx");
  const [gsPrefix, setGsPrefix] = useState("google_sheet");
  const [kvRetailer, setKvRetailer] = useState("");
  const [kvClientId, setKvClientId] = useState("");
  const [kvClientSecret, setKvClientSecret] = useState("");
  const [sapoStore, setSapoStore] = useState("");
  const [sapoToken, setSapoToken] = useState("");

  // Jobs & Snapshots state
  const [jobs, setJobs] = useState<IngestJob[]>([]);
  const [snapshots, setSnapshots] = useState<SnapshotSummary[]>([]);
  const [quarantineTables, setQuarantineTables] = useState<QuarantineTable[]>([]);
  const [totalQuarantine, setTotalQuarantine] = useState(0);
  const [marts, setMarts] = useState<ApprovedMart[]>([]);
  const [martCols, setMartCols] = useState<{ table_name: string; column_name: string; tags: string[]; review_status: string }[]>([]);
  const [martName, setMartName] = useState("mart_don_hang_hop_le");
  const [martSql, setMartSql] = useState("");
  const [martDesc, setMartDesc] = useState("");
  const [selectedSourceCols, setSelectedSourceCols] = useState<string[]>([]);
  const [pollingJobId, setPollingJobId] = useState<string | null>(null);
  const [notice, setNotice] = useState<{ type: "ok" | "err"; text: string } | null>(null);

  const loadOwnerMeta = async () => {
    if (!principal.is_owner) return;
    try {
      const [cRes, jRes, sRes, qRes, mRes] = await Promise.all([
        api.listConnectors(workspaceId),
        api.listJobs(workspaceId),
        api.listSnapshots(workspaceId),
        api.getQuarantine(workspaceId),
        api.listMarts(workspaceId),
      ]);
      setConnectors(cRes.connectors);
      setJobs(jRes.jobs);
      setSnapshots(sRes.snapshots);
      setQuarantineTables(qRes.tables);
      setTotalQuarantine(qRes.total_quarantined_rows);
      setMarts(mRes.marts);
      setMartCols(mRes.available_columns);
    } catch {
      // ignore
    }
  };

  useEffect(() => {
    loadOwnerMeta();
  }, [workspaceId, principal.is_owner]);

  useEffect(() => {
    const first = wsStatus?.tables?.[0]?.table_name || null;
    if (first && !selectedTable) {
      loadTablePreview(first);
    }
  }, [wsStatus?.tables]);

  // Poll active async job until terminal state
  useEffect(() => {
    if (!pollingJobId) return;
    const timer = setInterval(async () => {
      try {
        const res = await api.getJob(workspaceId, pollingJobId);
        const st = res.job.state;
        await loadOwnerMeta();
        if (st === "READY") {
          setPollingJobId(null);
          setNotice({ type: "ok", text: `Đã nạp dữ liệu thành công (snapshot ${res.job.snapshot_id || ""}).` });
          onDataUpdated();
        } else if (st === "FAILED") {
          setPollingJobId(null);
          setNotice({
            type: "err",
            text: `Tiến trình nạp dữ liệu thất bại: ${res.job.error_message || res.job.error_code || "Lỗi không xác định"}`,
          });
        }
      } catch {
        setPollingJobId(null);
      }
    }, 1000);
    return () => clearInterval(timer);
  }, [pollingJobId, workspaceId]);

  const loadTablePreview = async (tableName: string) => {
    setSelectedTable(tableName);
    setSubView("tables");
    setPreviewLoading(true);
    try {
      const data = await api.tablePreview(workspaceId, tableName, 30);
      setPreview(data);
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không đọc được dữ liệu bảng" });
    } finally {
      setPreviewLoading(false);
    }
  };

  const handleAsyncUpload = async (e: React.FormEvent) => {
    e.preventDefault();
    if (files.length === 0) return;
    setUploading(true);
    setNotice(null);
    try {
      const res = await api.uploadFilesAsync(workspaceId, files, ingestMode, confirmReduction);
      setFiles([]);
      setPollingJobId(res.job_id);
      setNotice({ type: "ok", text: `Đã đưa vào hàng đợi xử lý nền (Job ${res.job_id}). Bạn vẫn có thể hỏi đáp bình thường.` });
      await loadOwnerMeta();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Tải file thất bại" });
    } finally {
      setUploading(false);
    }
  };

  const handleCreateConnector = async (e: React.FormEvent) => {
    e.preventDefault();
    setNotice(null);
    try {
      let config: Record<string, unknown> = {};
      if (connKind === "google_sheets") {
        config = { sheet_url: gsUrl, export_format: gsFormat, table_prefix: gsPrefix };
      } else if (connKind === "kiotviet") {
        config = { retailer: kvRetailer, client_id: kvClientId, client_secret: kvClientSecret };
      } else {
        config = { store_domain: sapoStore, access_token: sapoToken };
      }
      await api.createConnector(workspaceId, {
        name: connName || (connKind === "google_sheets" ? "Google Sheets" : connKind.toUpperCase()),
        kind: connKind,
        config,
        sync_interval_minutes: connInterval,
      });
      setConnName("");
      setGsUrl("");
      setKvClientSecret("");
      setSapoToken("");
      setNotice({ type: "ok", text: "Đã lưu kết nối. Bấm 'Đồng bộ ngay' để kéo dữ liệu về workspace." });
      await loadOwnerMeta();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không thể lưu kết nối" });
    }
  };

  const handleSyncConnector = async (connectorId: string) => {
    setNotice(null);
    try {
      const res = await api.syncConnector(workspaceId, connectorId);
      setPollingJobId(res.job_id);
      setNotice({ type: "ok", text: `Đang đồng bộ nền (${res.source_label}) — Job ${res.job_id}...` });
      await loadOwnerMeta();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Đồng bộ thất bại" });
    }
  };

  const handleDeleteConnector = async (connectorId: string) => {
    await api.deleteConnector(workspaceId, connectorId);
    await loadOwnerMeta();
  };

  const handleRollback = async (snapshotId: string) => {
    setNotice(null);
    try {
      const res = await api.rollbackSnapshot(workspaceId, snapshotId);
      setNotice({ type: "ok", text: `Đã khôi phục dữ liệu về snapshot ${res.active_snapshot_id}.` });
      await loadOwnerMeta();
      onDataUpdated();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Khôi phục snapshot thất bại" });
    }
  };

  const toggleSourceCol = (key: string) => {
    setSelectedSourceCols((prev) => (prev.includes(key) ? prev.filter((x) => x !== key) : [...prev, key]));
  };

  const handleSaveMart = async (e: React.FormEvent) => {
    e.preventDefault();
    setNotice(null);
    const pairs: [string, string][] = selectedSourceCols.map((k) => {
      const [t, c] = k.split(".");
      return [t, c];
    });
    try {
      const res = await api.saveMart(workspaceId, {
        mart_name: martName,
        sql: martSql,
        source_columns: pairs,
        description: martDesc,
      });
      setMartSql("");
      setMartDesc("");
      setSelectedSourceCols([]);
      setNotice({
        type: "ok",
        text: `Đã tạo Approved Mart '${res.mart.mart_name}' và kế thừa nhãn RBAC sang ${res.roles_materialized.length} vai trò.`,
      });
      await loadOwnerMeta();
      onDataUpdated();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Tạo Approved Mart thất bại" });
    }
  };

  const handleDeleteMart = async (name: string) => {
    await api.deleteMart(workspaceId, name);
    await loadOwnerMeta();
    onDataUpdated();
  };

  return (
    <div className="flex flex-1 min-h-0">
      {/* Contextual Left Sidebar (WrenAI Modeling/Data Tree) */}
      <aside className="w-[272px] shrink-0 bg-[#fafafa] border-r border-[#e5e7eb] flex flex-col">
        <div className="p-3 border-b border-[#f0f0f0] space-y-1">
          <button
            type="button"
            onClick={() => setSubView("tables")}
            className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
              subView === "tables" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
            }`}
          >
            <Table2 className="w-3.5 h-3.5" />
            <span>Bảng & Xem trước dữ liệu</span>
          </button>
          {principal.is_owner && (
            <>
              <button
                type="button"
                onClick={() => setSubView("upload")}
                className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
                  subView === "upload" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
                }`}
              >
                <Upload className="w-3.5 h-3.5" />
                <span>Tải file lên (Async Queue)</span>
              </button>
              <button
                type="button"
                onClick={() => setSubView("connectors")}
                className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
                  subView === "connectors" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
                }`}
              >
                <Link2 className="w-3.5 h-3.5" />
                <span>Kết nối tự động ({connectors.length})</span>
              </button>
              <button
                type="button"
                onClick={() => setSubView("jobs")}
                className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
                  subView === "jobs" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
                }`}
              >
                <History className="w-3.5 h-3.5" />
                <span>Tiến trình & Snapshot</span>
              </button>
              <button
                type="button"
                onClick={() => setSubView("quarantine")}
                className={`w-full flex items-center justify-between px-2.5 py-2 rounded text-xs font-medium transition-colors ${
                  subView === "quarantine" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
                }`}
              >
                <span className="flex items-center gap-2">
                  <AlertTriangle className="w-3.5 h-3.5" />
                  <span>Dữ liệu lỗi (Quarantine)</span>
                </span>
                {totalQuarantine > 0 && (
                  <span className="px-1.5 py-0.5 rounded bg-amber-100 text-amber-800 text-[10px] font-mono">
                    {totalQuarantine}
                  </span>
                )}
              </button>
              <button
                type="button"
                onClick={() => setSubView("marts")}
                className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
                  subView === "marts" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
                }`}
              >
                <Layers className="w-3.5 h-3.5" />
                <span>Approved Marts ({marts.length})</span>
              </button>
            </>
          )}
        </div>

        <div className="flex-1 overflow-y-auto px-3 py-3">
          <div className="text-[11px] font-semibold uppercase tracking-wider text-[#8c8c8c] mb-2">
            Bảng dữ liệu ({wsStatus?.tables.length || 0})
          </div>
          <div className="space-y-1">
            {(wsStatus?.tables || []).map((t) => (
              <button
                key={t.table_name}
                type="button"
                onClick={() => loadTablePreview(t.table_name)}
                className={`w-full text-left px-2.5 py-2 rounded text-xs flex items-center justify-between transition-colors ${
                  selectedTable === t.table_name && subView === "tables"
                    ? "bg-white border border-[#d9d9d9] text-[#262626] font-medium shadow-2xs"
                    : "text-[#595959] hover:bg-[#f0f0f0]"
                }`}
              >
                <span className="font-mono truncate">{t.table_name}</span>
                <span className="text-[11px] text-[#8c8c8c] tabular-nums">{t.row_count.toLocaleString("vi-VN")}</span>
              </button>
            ))}
          </div>
        </div>
      </aside>

      {/* Main Content Area */}
      <main className="flex-1 overflow-y-auto bg-white p-6">
        <div className="max-w-5xl mx-auto space-y-5">
          {notice && (
            <div
              className={`px-4 py-3 rounded-md border text-xs flex items-center justify-between ${
                notice.type === "ok"
                  ? "bg-blue-50/70 border-blue-200 text-blue-900"
                  : "bg-red-50 border-red-200 text-red-800"
              }`}
            >
              <span>{notice.text}</span>
              <button type="button" onClick={() => setNotice(null)} className="text-[11px] underline ml-4">
                Đóng
              </button>
            </div>
          )}

          {/* SUBVIEW 1: TABLE PREVIEW */}
          {subView === "tables" && (
            <div className="space-y-4">
              <div className="flex items-center justify-between">
                <div>
                  <h2 className="text-base font-semibold text-[#262626]">
                    {selectedTable ? `Bảng: ${selectedTable}` : "Chưa có bảng dữ liệu"}
                  </h2>
                  <p className="text-xs text-[#65676c] mt-0.5">
                    Dữ liệu hiển thị tuân thủ đúng phân quyền cột (TBAC) và bộ lọc dòng (RLS) của tài khoản hiện tại.
                  </p>
                </div>
                {preview && (
                  <span className="text-xs font-mono text-[#595959] bg-[#fafafa] border border-[#e5e7eb] px-2.5 py-1 rounded">
                    Hiển thị {preview.rows.length} / {preview.total_rows.toLocaleString("vi-VN")} dòng
                  </span>
                )}
              </div>

              {previewLoading ? (
                <div className="py-12 text-center text-xs text-[#8c8c8c]">Đang tải xem trước dữ liệu...</div>
              ) : preview ? (
                <div className="border border-[#e5e7eb] rounded-lg overflow-x-auto">
                  <table className="min-w-full text-xs">
                    <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                      <tr>
                        {preview.columns.map((c) => (
                          <th key={c} className="px-3 py-2.5 text-left font-mono font-semibold text-[#434343] whitespace-nowrap">
                            {c}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#f0f0f0]">
                      {preview.rows.map((row, ri) => (
                        <tr key={ri} className={ri % 2 === 1 ? "bg-[#fafafa]/50" : "bg-white"}>
                          {row.map((cell, ci) => (
                            <td key={ci} className="px-3 py-2 text-[#262626] tabular-nums whitespace-nowrap">
                              {cell === null || cell === undefined ? "—" : String(cell)}
                            </td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <div className="border border-dashed border-[#d9d9d9] rounded-lg p-10 text-center text-xs text-[#8c8c8c]">
                  Chưa có bảng nào được nạp hoặc cấp quyền cho tài khoản này.
                </div>
              )}
            </div>
          )}

          {/* SUBVIEW 2: ASYNC FILE UPLOAD */}
          {subView === "upload" && principal.is_owner && (
            <form onSubmit={handleAsyncUpload} className="space-y-4 max-w-2xl">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Tải tệp dữ liệu (Hàng đợi xử lý nền)</h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Hỗ trợ `.csv`, `.xlsx` (nhiều sheet), `.sqlite`. File lớn chạy nền qua Async Queue, không chặn API hỏi đáp.
                </p>
              </div>

              <label className="block border-2 border-dashed border-[#d9d9d9] hover:border-[#1d4ed8] rounded-lg p-8 text-center cursor-pointer transition-colors bg-[#fafafa]/40">
                <Upload className="w-6 h-6 mx-auto text-[#8c8c8c] mb-2" />
                <span className="text-sm font-medium text-[#262626] block">
                  {files.length > 0 ? `Đã chọn ${files.length} tệp` : "Chọn tệp CSV, Excel (.xlsx) hoặc SQLite"}
                </span>
                <span className="text-xs text-[#8c8c8c] block mt-1">
                  {files.length > 0 ? files.map((f) => f.name).join(", ") : "Tối đa 100 MB / tệp"}
                </span>
                <input
                  type="file"
                  multiple
                  accept=".csv,.xlsx,.sqlite,.db"
                  className="hidden"
                  onChange={(e) => setFiles(Array.from(e.target.files || []))}
                />
              </label>

              <div className="grid sm:grid-cols-2 gap-4">
                <div>
                  <label className="block text-xs font-medium text-[#434343] mb-1">Chế độ nạp (Ingest Mode)</label>
                  <select
                    value={ingestMode}
                    onChange={(e) => setIngestMode(e.target.value)}
                    className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white"
                  >
                    <option value="auto">Tự động khuyến nghị (An toàn)</option>
                    <option value="full_replace">Thay thế toàn bộ (full_replace)</option>
                    <option value="row_upsert">Cập nhật theo khóa chính (row_upsert)</option>
                  </select>
                </div>
                <div className="flex items-end pb-2">
                  <label className="flex items-center gap-2 text-xs text-[#434343]">
                    <input
                      type="checkbox"
                      checked={confirmReduction}
                      onChange={(e) => setConfirmReduction(e.target.checked)}
                    />
                    <span>Xác nhận cho phép giảm số dòng so với snapshot cũ</span>
                  </label>
                </div>
              </div>

              <button
                type="submit"
                disabled={files.length === 0 || uploading}
                className="px-4 py-2 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium disabled:opacity-40"
              >
                {uploading ? "Đang gửi..." : "Đưa vào hàng đợi nạp dữ liệu"}
              </button>
            </form>
          )}

          {/* SUBVIEW 3: AUTO-SYNC CONNECTORS */}
          {subView === "connectors" && principal.is_owner && (
            <div className="space-y-6">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Kết nối dữ liệu tự động</h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Đồng bộ trực tiếp từ Google Sheets, KiotViet hoặc Sapo vào pipeline WAP. Mọi khóa bí mật đều được che khi hiển thị.
                </p>
              </div>

              {/* Selector Cards (DataLine style) */}
              <div className="grid sm:grid-cols-3 gap-3">
                {[
                  { id: "google_sheets" as const, title: "Google Sheets", desc: "Xuất trực tiếp nhiều sheet (XLSX) hoặc 1 tab (CSV)", icon: <FileSpreadsheet className="w-4 h-4 text-green-700" /> },
                  { id: "kiotviet" as const, title: "KiotViet POS", desc: "OAuth2 API: Hóa đơn, Chi tiết đơn, Sản phẩm, Khách hàng", icon: <Store className="w-4 h-4 text-blue-700" /> },
                  { id: "sapo" as const, title: "Sapo POS", desc: "Admin API: Đơn hàng, Chi nhánh, Trạng thái thanh toán", icon: <Store className="w-4 h-4 text-sky-700" /> },
                ].map((c) => (
                  <button
                    key={c.id}
                    type="button"
                    onClick={() => setConnKind(c.id)}
                    className={`text-left p-4 rounded-lg border transition-colors ${
                      connKind === c.id
                        ? "border-[#1d4ed8] bg-[#eff6ff]/40"
                        : "border-[#e5e7eb] hover:border-[#bfbfbf] bg-white"
                    }`}
                  >
                    <div className="flex items-center gap-2 font-medium text-sm text-[#262626]">
                      {c.icon}
                      <span>{c.title}</span>
                    </div>
                    <p className="text-xs text-[#65676c] mt-1">{c.desc}</p>
                  </button>
                ))}
              </div>

              {/* Config Form */}
              <form onSubmit={handleCreateConnector} className="border border-[#e5e7eb] rounded-lg p-5 bg-[#fafafa]/50 space-y-4">
                <div className="grid sm:grid-cols-2 gap-4">
                  <div>
                    <label className="block text-xs font-medium text-[#434343] mb-1">Tên kết nối</label>
                    <input
                      type="text"
                      required
                      value={connName}
                      onChange={(e) => setConnName(e.target.value)}
                      placeholder={connKind === "google_sheets" ? "Sổ doanh thu Google Sheet" : "POS Chính"}
                      className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                  <div>
                    <label className="block text-xs font-medium text-[#434343] mb-1">Chu kỳ tự động đồng bộ (phút, 0 = thủ công)</label>
                    <input
                      type="number"
                      min={0}
                      max={10080}
                      value={connInterval}
                      onChange={(e) => setConnInterval(Number(e.target.value))}
                      className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                </div>

                {connKind === "google_sheets" && (
                  <div className="grid sm:grid-cols-3 gap-4">
                    <div className="sm:col-span-2">
                      <label className="block text-xs font-medium text-[#434343] mb-1">Đường dẫn Google Sheets</label>
                      <input
                        type="text"
                        required
                        value={gsUrl}
                        onChange={(e) => setGsUrl(e.target.value)}
                        placeholder="https://docs.google.com/spreadsheets/d/..."
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Định dạng tải</label>
                      <select
                        value={gsFormat}
                        onChange={(e) => setGsFormat(e.target.value as "xlsx" | "csv")}
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white"
                      >
                        <option value="xlsx">XLSX (Toàn bộ các tab)</option>
                        <option value="csv">CSV (Chỉ 1 tab theo gid)</option>
                      </select>
                    </div>
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Tên tiền tố bảng</label>
                      <input
                        type="text"
                        value={gsPrefix}
                        onChange={(e) => setGsPrefix(e.target.value)}
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                  </div>
                )}

                {connKind === "kiotviet" && (
                  <div className="grid sm:grid-cols-3 gap-4">
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Tên gian hàng (Retailer)</label>
                      <input
                        type="text"
                        required
                        value={kvRetailer}
                        onChange={(e) => setKvRetailer(e.target.value)}
                        placeholder="ten_gian_hang"
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Client ID</label>
                      <input
                        type="text"
                        required
                        value={kvClientId}
                        onChange={(e) => setKvClientId(e.target.value)}
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Client Secret</label>
                      <input
                        type="password"
                        required
                        value={kvClientSecret}
                        onChange={(e) => setKvClientSecret(e.target.value)}
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                  </div>
                )}

                {connKind === "sapo" && (
                  <div className="grid sm:grid-cols-2 gap-4">
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Tên miền cửa hàng Sapo</label>
                      <input
                        type="text"
                        required
                        value={sapoStore}
                        onChange={(e) => setSapoStore(e.target.value)}
                        placeholder="myshop.mysapo.net"
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-xs font-medium text-[#434343] mb-1">Access Token (X-Sapo-Access-Token)</label>
                      <input
                        type="password"
                        required
                        value={sapoToken}
                        onChange={(e) => setSapoToken(e.target.value)}
                        className="w-full px-3 py-2 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                      />
                    </div>
                  </div>
                )}

                <button
                  type="submit"
                  className="px-4 py-2 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium"
                >
                  Lưu kết nối
                </button>
              </form>

              {/* Existing Connectors */}
              <div className="space-y-2.5">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-[#8c8c8c]">
                  Nguồn đã cấu hình ({connectors.length})
                </h3>
                {connectors.length === 0 ? (
                  <p className="text-xs text-[#8c8c8c]">Chưa có kết nối nào.</p>
                ) : (
                  connectors.map((c) => (
                    <div
                      key={c.connector_id}
                      className="border border-[#e5e7eb] rounded-lg p-4 flex flex-wrap items-center justify-between gap-3 bg-white"
                    >
                      <div className="space-y-1">
                        <div className="flex items-center gap-2">
                          <span className="text-sm font-medium text-[#262626]">{c.name}</span>
                          <span className="text-[11px] font-mono px-1.5 py-0.5 rounded bg-[#f5f5f5] text-[#595959]">
                            {c.kind}
                          </span>
                          {c.sync_interval_minutes > 0 && (
                            <span className="text-[11px] text-[#65676c]">Mỗi {c.sync_interval_minutes} phút</span>
                          )}
                        </div>
                        <div className="text-xs text-[#8c8c8c]">
                          {c.last_sync_at
                            ? `Đồng bộ gần nhất: ${c.last_sync_status || "—"} (${new Date(c.last_sync_at).toLocaleString("vi-VN")})`
                            : "Chưa đồng bộ lần nào"}
                          {c.last_sync_error && <span className="text-red-600 ml-2">· {c.last_sync_error}</span>}
                        </div>
                      </div>
                      <div className="flex items-center gap-2">
                        <button
                          type="button"
                          onClick={() => handleSyncConnector(c.connector_id)}
                          className="flex items-center gap-1.5 px-3 py-1.5 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium"
                        >
                          <RefreshCw className="w-3.5 h-3.5" />
                          <span>Đồng bộ ngay</span>
                        </button>
                        <button
                          type="button"
                          onClick={() => handleDeleteConnector(c.connector_id)}
                          className="p-1.5 rounded border border-[#e5e7eb] hover:bg-red-50 hover:text-red-700 text-[#65676c]"
                        >
                          <Trash2 className="w-3.5 h-3.5" />
                        </button>
                      </div>
                    </div>
                  ))
                )}
              </div>
            </div>
          )}

          {/* SUBVIEW 4: JOBS & SNAPSHOT ROLLBACK */}
          {subView === "jobs" && principal.is_owner && (
            <div className="space-y-6">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Tiến trình nạp dữ liệu (Async Queue)</h2>
                <div className="mt-3 border border-[#e5e7eb] rounded-lg overflow-hidden">
                  <table className="min-w-full text-xs">
                    <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                      <tr>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Job ID</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Nguồn</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Trạng thái</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Snapshot</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Cập nhật</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#f0f0f0]">
                      {jobs.map((j) => (
                        <tr key={j.job_id}>
                          <td className="px-3 py-2 font-mono">{j.job_id}</td>
                          <td className="px-3 py-2">{j.source_label || j.source_type || "ingest"}</td>
                          <td className="px-3 py-2">
                            <span
                              className={`inline-flex items-center gap-1 px-2 py-0.5 rounded font-medium ${
                                j.state === "READY"
                                  ? "bg-green-50 text-green-700"
                                  : j.state === "FAILED"
                                  ? "bg-red-50 text-red-700"
                                  : "bg-blue-50 text-blue-700"
                              }`}
                            >
                              {j.state === "READY" ? (
                                <CheckCircle2 className="w-3 h-3" />
                              ) : j.state === "FAILED" ? (
                                <XCircle className="w-3 h-3" />
                              ) : (
                                <Clock className="w-3 h-3" />
                              )}
                              {j.state}
                            </span>
                            {j.error_message && <div className="text-[11px] text-red-600 mt-0.5">{j.error_message}</div>}
                          </td>
                          <td className="px-3 py-2 font-mono text-[#595959]">{j.snapshot_id || "—"}</td>
                          <td className="px-3 py-2 text-[#8c8c8c]">{new Date(j.updated_at).toLocaleString("vi-VN")}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>

              <div>
                <h2 className="text-base font-semibold text-[#262626]">Lịch sử Snapshot (Write-Audit-Publish)</h2>
                <div className="mt-3 border border-[#e5e7eb] rounded-lg overflow-hidden">
                  <table className="min-w-full text-xs">
                    <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                      <tr>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Snapshot ID</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Trạng thái</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">Bảng</th>
                        <th className="px-3 py-2 text-left font-medium text-[#595959]">RBAC Version</th>
                        <th className="px-3 py-2 text-right font-medium text-[#595959]">Thao tác</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#f0f0f0]">
                      {snapshots.map((s) => (
                        <tr key={s.snapshot_id}>
                          <td className="px-3 py-2 font-mono">{s.snapshot_id}</td>
                          <td className="px-3 py-2">
                            {s.is_active ? (
                              <span className="px-2 py-0.5 rounded bg-green-50 text-green-700 font-medium">Đang hoạt động</span>
                            ) : (
                              <span className="text-[#8c8c8c]">{s.publish_status}</span>
                            )}
                          </td>
                          <td className="px-3 py-2 tabular-nums">{s.tables_count}</td>
                          <td className="px-3 py-2 font-mono text-[#65676c]">{s.rbac_policy_version || "—"}</td>
                          <td className="px-3 py-2 text-right">
                            {!s.is_active && (
                              <button
                                type="button"
                                onClick={() => handleRollback(s.snapshot_id)}
                                className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-[#d9d9d9] hover:border-[#1d4ed8] text-[#262626]"
                              >
                                <RotateCcw className="w-3 h-3" />
                                <span>Khôi phục</span>
                              </button>
                            )}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
          )}

          {/* SUBVIEW 5: QUARANTINE INSPECTOR (PACKAGE B) */}
          {subView === "quarantine" && principal.is_owner && (
            <div className="space-y-5">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Kiểm tra dữ liệu lỗi (Quarantine)</h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Các dòng Excel/CSV sai định dạng ngày/số đã được tách riêng để không làm sai lệch báo cáo. Tải file CSV lỗi để đối chiếu và sửa ở file gốc.
                </p>
              </div>
              {quarantineTables.length === 0 ? (
                <div className="border border-[#e5e7eb] rounded-lg p-8 text-center text-xs text-green-700 bg-green-50/40">
                  Không có dòng dữ liệu lỗi nào trong snapshot đang hoạt động.
                </div>
              ) : (
                quarantineTables.map((qt) => (
                  <div key={qt.table_name} className="border border-[#e5e7eb] rounded-lg overflow-hidden">
                    <div className="px-4 py-3 bg-[#fafafa] border-b border-[#e5e7eb] flex items-center justify-between">
                      <div className="text-xs font-semibold text-[#262626]">
                        Bảng <span className="font-mono">{qt.table_name}</span> · {qt.quarantined_rows} dòng lỗi
                      </div>
                      <button
                        type="button"
                        onClick={() => api.downloadQuarantineCsv(workspaceId, qt.table_name)}
                        className="inline-flex items-center gap-1.5 px-3 py-1 rounded bg-white border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs font-medium text-[#262626]"
                      >
                        <Download className="w-3.5 h-3.5" />
                        <span>Tải CSV lỗi (Excel)</span>
                      </button>
                    </div>
                    <div className="overflow-x-auto max-h-72">
                      <table className="min-w-full text-xs">
                        <thead className="bg-white border-b border-[#f0f0f0]">
                          <tr>
                            {qt.columns.map((c) => (
                              <th key={c} className="px-3 py-2 text-left font-mono font-medium text-[#595959] whitespace-nowrap">
                                {c}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-[#f0f0f0]">
                          {qt.sample_rows.map((r, ri) => (
                            <tr key={ri}>
                              {r.map((cell, ci) => (
                                <td key={ci} className="px-3 py-1.5 text-[#262626] whitespace-nowrap">
                                  {cell ?? "—"}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                ))
              )}
            </div>
          )}

          {/* SUBVIEW 6: APPROVED MART BUILDER (PACKAGE B) */}
          {subView === "marts" && principal.is_owner && (
            <div className="space-y-6">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Approved Marts (Tầng Gold chuẩn hóa)</h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Tạo bảng Gold tổng hợp sẵn (vd: <span className="font-mono">mart_don_hang_hop_le</span>). Mart tự động kế thừa nhãn độ nhạy (TBAC) của các cột nguồn đã khai báo; không khai báo nguồn sẽ tự khóa chỉ Owner xem.
                </p>
              </div>

              <form onSubmit={handleSaveMart} className="border border-[#e5e7eb] rounded-lg p-5 bg-[#fafafa]/60 space-y-4">
                <div className="grid sm:grid-cols-2 gap-3">
                  <div>
                    <label className="block text-xs font-medium text-[#434343] mb-1">Tên Mart (bắt đầu bằng mart_)</label>
                    <input
                      type="text"
                      required
                      value={martName}
                      onChange={(e) => setMartName(e.target.value)}
                      placeholder="mart_doanh_thu_chi_nhanh"
                      className="w-full px-3 py-1.5 text-xs font-mono border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                  <div>
                    <label className="block text-xs font-medium text-[#434343] mb-1">Mô tả ngắn</label>
                    <input
                      type="text"
                      value={martDesc}
                      onChange={(e) => setMartDesc(e.target.value)}
                      placeholder="Tổng hợp doanh thu theo chi nhánh và ngày"
                      className="w-full px-3 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                </div>

                <div>
                  <label className="block text-xs font-medium text-[#434343] mb-1">SQL định nghĩa Mart (SELECT)</label>
                  <textarea
                    required
                    rows={4}
                    value={martSql}
                    onChange={(e) => setMartSql(e.target.value)}
                    placeholder="SELECT chi_nhanh, SUM(doanh_thu) AS tong_doanh_thu FROM ban_hang GROUP BY chi_nhanh"
                    className="w-full p-3 text-xs font-mono border border-[#d9d9d9] rounded bg-white"
                  />
                </div>

                <div>
                  <label className="block text-xs font-medium text-[#434343] mb-1.5">
                    Cột nguồn (Lineage để kế thừa phân quyền RBAC)
                  </label>
                  <div className="flex flex-wrap gap-1.5 max-h-28 overflow-y-auto p-2 border border-[#e5e7eb] rounded bg-white">
                    {martCols.map((mc) => {
                      const k = `${mc.table_name}.${mc.column_name}`;
                      const checked = selectedSourceCols.includes(k);
                      return (
                        <button
                          key={k}
                          type="button"
                          onClick={() => toggleSourceCol(k)}
                          className={`px-2 py-0.5 rounded border text-[11px] font-mono ${
                            checked
                              ? "bg-[#e6f0ff] border-[#1d4ed8] text-[#1d4ed8] font-medium"
                              : "bg-[#fafafa] border-[#e5e7eb] text-[#595959]"
                          }`}
                        >
                          {k}
                        </button>
                      );
                    })}
                  </div>
                </div>

                <button type="submit" className="px-4 py-2 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium">
                  Vật liệu hóa Mart & Rebuild Role DB
                </button>
              </form>

              <div className="space-y-2.5">
                {marts.map((m) => (
                  <div key={m.mart_name} className="border border-[#e5e7eb] rounded-lg p-4 space-y-2 bg-white">
                    <div className="flex items-center justify-between">
                      <div>
                        <span className="text-sm font-mono font-semibold text-[#262626]">{m.mart_name}</span>
                        {m.description && <span className="text-xs text-[#65676c] ml-2">· {m.description}</span>}
                      </div>
                      <button
                        type="button"
                        onClick={() => handleDeleteMart(m.mart_name)}
                        className="p-1.5 rounded hover:bg-red-50 text-[#8c8c8c] hover:text-red-700"
                      >
                        <Trash2 className="w-3.5 h-3.5" />
                      </button>
                    </div>
                    <pre className="p-2.5 rounded bg-[#1f2937] text-slate-100 text-[11px] font-mono overflow-x-auto">
                      <code>{m.sql}</code>
                    </pre>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </main>
    </div>
  );
};
