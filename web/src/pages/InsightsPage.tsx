import React, { useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Bell,
  CheckCircle2,
  Code2,
  Pin,
  Play,
  Plus,
  RefreshCw,
  Search,
  Trash2,
  Zap,
} from "lucide-react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { api } from "../api/client";
import type {
  CompiledMonitorPreview,
  Principal,
  WatchdogInsight,
  WatchdogRunReport,
  WorkspaceMonitor,
} from "../types/api";

interface InsightsPageProps {
  workspaceId: string;
  principal: Principal;
}

export const InsightsPage: React.FC<InsightsPageProps> = ({ workspaceId, principal }) => {
  const [subTab, setSubTab] = useState<"watchdog" | "monitors">("watchdog");

  // Stage 1 & 2 Watchdog state
  const [report, setReport] = useState<WatchdogRunReport | null>(null);
  const [runningMode, setRunningMode] = useState<"scan_only" | "deep_investigate" | null>(null);
  const [expandedSql, setExpandedSql] = useState<Record<string, boolean>>({});
  const [pinnedIds, setPinnedIds] = useState<Record<string, boolean>>({});

  // Custom NL Monitors state
  const [monitors, setMonitors] = useState<WorkspaceMonitor[]>([]);
  const [condNl, setCondNl] = useState("");
  const [monName, setMonName] = useState("");
  const [autoInv, setAutoInv] = useState(false);
  const [compiling, setCompiling] = useState(false);
  const [compiled, setCompiled] = useState<CompiledMonitorPreview | null>(null);
  const [runningMonId, setRunningMonId] = useState<string | null>(null);

  const [error, setError] = useState<string | null>(null);

  const loadAll = async () => {
    try {
      const repRes = await api.getLatestInsights(workspaceId);
      setReport(repRes.report);
      if (principal.is_owner) {
        const mRes = await api.listMonitors(workspaceId);
        setMonitors(mRes.monitors);
      }
    } catch {
      // ignore
    }
  };

  useEffect(() => {
    loadAll();
  }, [workspaceId, principal.is_owner]);

  const handleRun = async (mode: "scan_only" | "deep_investigate") => {
    setRunningMode(mode);
    setError(null);
    try {
      const res = await api.runWatchdogInsights(workspaceId, {
        mode,
        max_signals: 6,
        max_investigations: 2,
      });
      setReport(res.report);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Không thể chạy quét bất thường");
    } finally {
      setRunningMode(null);
    }
  };

  const handlePinSignal = async (ins: WatchdogInsight) => {
    if (!ins.verified_sql) return;
    await api.createDashboardPin(workspaceId, {
      title: ins.title.slice(0, 120),
      question: ins.title,
      verified_sql: ins.verified_sql,
      chart_type: ins.chart_type === "line" ? "line" : "bar",
    });
    setPinnedIds((p) => ({ ...p, [ins.insight_id]: true }));
  };

  const handleCompileMonitor = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!condNl.trim()) return;
    setCompiling(true);
    setError(null);
    setCompiled(null);
    try {
      const res = await api.compileMonitor(workspaceId, condNl.trim());
      setCompiled(res);
      if (!monName.trim()) setMonName(res.suggested_name);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Không thể biên dịch quy tắc theo dõi");
    } finally {
      setCompiling(false);
    }
  };

  const handleSaveCompiledMonitor = async () => {
    if (!compiled) return;
    setError(null);
    try {
      await api.createMonitor(workspaceId, {
        name: monName.trim() || compiled.suggested_name,
        condition_nl: condNl.trim(),
        check_sql: compiled.check_sql,
        auto_investigate: autoInv,
      });
      setCondNl("");
      setMonName("");
      setCompiled(null);
      await loadAll();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Không thể lưu Monitor");
    }
  };

  const handleRunMonitor = async (monId: string, investigate: boolean) => {
    setRunningMonId(monId);
    setError(null);
    try {
      await api.runMonitor(workspaceId, monId, investigate);
      await loadAll();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Lỗi chạy kiểm tra Monitor");
    } finally {
      setRunningMonId(null);
    }
  };

  const handleDeleteMonitor = async (monId: string) => {
    await api.deleteMonitor(workspaceId, monId);
    await loadAll();
  };

  const sevBadge = (sev: WatchdogInsight["severity"]) => {
    if (sev === "high") return "bg-red-50 text-red-700 border-red-200";
    if (sev === "medium") return "bg-amber-50 text-amber-800 border-amber-200";
    return "bg-blue-50 text-blue-700 border-blue-200";
  };

  const sevLabel = (sev: WatchdogInsight["severity"]) =>
    sev === "high" ? "Mức cao" : sev === "medium" ? "Trung bình" : "Thông tin";

  const triggeredCount = monitors.filter((m) => m.last_triggered).length;

  return (
    <div className="flex flex-1 min-h-0">
      <aside className="w-[272px] shrink-0 bg-[#fafafa] border-r border-[#e5e7eb] p-3 space-y-1">
        <button
          type="button"
          onClick={() => setSubTab("watchdog")}
          className={`w-full flex items-center justify-between px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "watchdog" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <span className="flex items-center gap-2">
            <Activity className="w-3.5 h-3.5" />
            <span>Quét thống kê tự động</span>
          </span>
          {report && report.signals_detected > 0 && (
            <span className="px-1.5 py-0.5 rounded bg-blue-100 text-blue-800 text-[10px] font-mono">
              {report.signals_detected}
            </span>
          )}
        </button>

        {principal.is_owner && (
          <button
            type="button"
            onClick={() => setSubTab("monitors")}
            className={`w-full flex items-center justify-between px-2.5 py-2 rounded text-xs font-medium transition-colors ${
              subTab === "monitors" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
            }`}
          >
            <span className="flex items-center gap-2">
              <Bell className="w-3.5 h-3.5" />
              <span>Quy tắc riêng của shop</span>
            </span>
            {triggeredCount > 0 ? (
              <span className="px-1.5 py-0.5 rounded bg-red-100 text-red-700 text-[10px] font-mono">
                {triggeredCount} báo
              </span>
            ) : (
              <span className="text-[10px] font-mono text-[#8c8c8c]">{monitors.length}</span>
            )}
          </button>
        )}

        <div className="mt-6 pt-4 border-t border-[#e5e7eb] px-2 text-[11px] text-[#65676c] leading-relaxed">
          Mỗi khi dữ liệu mới được nạp (Upload / Google Sheets / KiotViet / Sapo), hệ thống tự động chạy quét thống kê và kiểm tra toàn bộ Quy tắc theo dõi trong ~100ms (0 LLM).
        </div>
      </aside>

      <main className="flex-1 overflow-y-auto bg-[#fafafa] p-6">
        <div className="max-w-5xl mx-auto space-y-5">
          {error && (
            <div className="px-4 py-3 rounded border border-red-200 bg-red-50 text-xs text-red-700">{error}</div>
          )}

          {/* SUBTAB 1: UNIVERSAL STATISTICAL WATCHDOG */}
          {subTab === "watchdog" && (
            <>
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h1 className="text-lg font-semibold text-[#262626]">Quét bất thường tự động & Điều tra gốc rễ</h1>
                  <p className="text-xs text-[#65676c] mt-0.5">
                    Phát hiện chuyện lạ bằng nguyên lý thống kê phổ quát (không hardcode ngành nghề) và gọi Agent điều tra nguyên nhân khi cần.
                  </p>
                </div>
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={runningMode !== null}
                    onClick={() => handleRun("scan_only")}
                    className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded bg-white border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs font-medium text-[#262626] disabled:opacity-50"
                  >
                    <Zap className="w-3.5 h-3.5 text-amber-600" />
                    <span>{runningMode === "scan_only" ? "Đang quét..." : "Quét nhanh (<1s, 0 LLM)"}</span>
                  </button>
                  <button
                    type="button"
                    disabled={runningMode !== null}
                    onClick={() => handleRun("deep_investigate")}
                    className="inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium disabled:opacity-50"
                  >
                    <Play className="w-3.5 h-3.5" />
                    <span>
                      {runningMode === "deep_investigate"
                        ? "Agent đang điều tra đa bước..."
                        : "Điều tra gốc rễ bằng Agent"}
                    </span>
                  </button>
                </div>
              </div>

              {report && (
                <div className="bg-white border border-[#e5e7eb] rounded-lg px-4 py-2.5 flex flex-wrap items-center justify-between gap-2 text-xs text-[#595959]">
                  <div className="flex items-center gap-4">
                    <span>
                      Phát hiện <strong className="text-[#262626]">{report.signals_detected}</strong> tín hiệu
                    </span>
                    <span>
                      Đã điều tra sâu: <strong className="text-[#262626]">{report.signals_investigated}</strong>
                    </span>
                    <span className="font-mono text-[11px]">
                      Quét thống kê: {report.scan_ms} ms · Tổng: {report.total_ms} ms
                    </span>
                  </div>
                  <span className="text-[11px] text-[#8c8c8c]">
                    Snapshot {report.snapshot_id} · {new Date(report.created_at).toLocaleString("vi-VN")}
                  </span>
                </div>
              )}

              {!report ? (
                <div className="bg-white border border-dashed border-[#d9d9d9] rounded-lg p-12 text-center space-y-2">
                  <Search className="w-6 h-6 mx-auto text-[#8c8c8c]" />
                  <p className="text-sm font-medium text-[#262626]">Chưa có bản quét Watchdog nào</p>
                  <p className="text-xs text-[#8c8c8c]">
                    Hệ thống sẽ tự động quét ngay khi bạn nạp file mới, hoặc bấm nút phía trên để chạy ngay.
                  </p>
                </div>
              ) : report.insights.length === 0 ? (
                <div className="bg-white border border-[#e5e7eb] rounded-lg p-8 text-center text-xs text-green-700">
                  Không phát hiện bất thường thống kê đáng kể nào trong phạm vi dữ liệu hiện tại.
                </div>
              ) : (
                <div className="space-y-4">
                  {report.insights.map((ins) => (
                    <div key={ins.insight_id} className="bg-white border border-[#e5e7eb] rounded-lg overflow-hidden">
                      <div className="px-5 py-3.5 border-b border-[#f0f0f0] flex flex-wrap items-start justify-between gap-3">
                        <div className="space-y-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className={`px-2 py-0.5 rounded border text-[11px] font-medium ${sevBadge(ins.severity)}`}>
                              {sevLabel(ins.severity)}
                            </span>
                            <span className="text-[11px] font-mono px-1.5 py-0.5 rounded bg-[#f5f5f5] text-[#595959]">
                              {ins.table_name}
                            </span>
                            {ins.investigated && (
                              <span className="inline-flex items-center gap-1 text-[11px] text-green-700 font-medium">
                                <CheckCircle2 className="w-3 h-3" />
                                Agent đã điều tra & kiểm chứng ({ins.investigation_llm_calls} lượt)
                              </span>
                            )}
                          </div>
                          <h3 className="text-sm font-semibold text-[#262626]">{ins.title}</h3>
                          <p className="text-xs text-[#595959]">{ins.metric_summary}</p>
                        </div>

                        <div className="flex items-center gap-1.5 shrink-0">
                          {principal.ui_can_view_sql && ins.verified_sql && (
                            <>
                              <button
                                type="button"
                                onClick={() => setExpandedSql((m) => ({ ...m, [ins.insight_id]: !m[ins.insight_id] }))}
                                className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-[#d9d9d9] hover:bg-[#fafafa] text-xs text-[#434343]"
                              >
                                <Code2 className="w-3.5 h-3.5" />
                                <span>SQL</span>
                              </button>
                              <button
                                type="button"
                                disabled={pinnedIds[ins.insight_id]}
                                onClick={() => handlePinSignal(ins)}
                                className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs text-[#262626] disabled:opacity-50"
                              >
                                <Pin className="w-3.5 h-3.5" />
                                <span>{pinnedIds[ins.insight_id] ? "Đã ghim" : "Ghim"}</span>
                              </button>
                            </>
                          )}
                        </div>
                      </div>

                      <div className="p-5 space-y-4">
                        {ins.chart_rows && ins.chart_rows.length >= 2 && (
                          <div className="h-52 w-full border border-[#f0f0f0] rounded p-2">
                            <ResponsiveContainer width="100%" height="100%">
                              {ins.chart_type === "line" ? (
                                <LineChart data={ins.chart_rows}>
                                  <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                                  <XAxis dataKey="label" tick={{ fontSize: 11, fill: "#595959" }} />
                                  <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                                  <Tooltip />
                                  <Line type="monotone" dataKey="value" stroke="#1d4ed8" strokeWidth={2} dot={{ r: 3 }} />
                                </LineChart>
                              ) : (
                                <BarChart data={ins.chart_rows}>
                                  <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                                  <XAxis dataKey="label" tick={{ fontSize: 11, fill: "#595959" }} />
                                  <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                                  <Tooltip />
                                  <Bar dataKey="value" fill="#1d4ed8" radius={[3, 3, 0, 0]} />
                                </BarChart>
                              )}
                            </ResponsiveContainer>
                          </div>
                        )}

                        {ins.investigated && (ins.root_cause_summary || ins.findings.length > 0) && (
                          <div className="border border-blue-200/80 bg-blue-50/30 rounded-lg p-4 space-y-3">
                            <div className="text-xs font-semibold text-[#1d4ed8] flex items-center gap-1.5">
                              <AlertTriangle className="w-3.5 h-3.5" />
                              <span>Kết quả điều tra nguyên nhân gốc rễ (Agent Multi-Step)</span>
                            </div>
                            {ins.root_cause_summary && (
                              <p className="text-xs text-[#262626] leading-relaxed">{ins.root_cause_summary}</p>
                            )}
                            {ins.findings.length > 0 && (
                              <div className="grid sm:grid-cols-2 gap-2.5">
                                {ins.findings.map((f, i) => (
                                  <div key={i} className="p-2.5 rounded bg-white border border-[#e5e7eb]">
                                    <div className="text-xs font-medium text-[#262626]">{f.title}</div>
                                    <p className="text-[11px] text-[#595959] mt-0.5 leading-relaxed">{f.detail}</p>
                                  </div>
                                ))}
                              </div>
                            )}
                            {ins.recommendations.length > 0 && (
                              <div className="pt-1 border-t border-blue-100 space-y-1">
                                <div className="text-[11px] font-semibold text-[#434343]">Đề xuất hành động:</div>
                                <ul className="list-disc pl-4 text-xs text-[#262626] space-y-1">
                                  {ins.recommendations.map((rec, i) => (
                                    <li key={i}>
                                      <span className="font-medium">{rec.action}</span>
                                      {rec.rationale ? <span className="text-[#595959]"> — {rec.rationale}</span> : null}
                                    </li>
                                  ))}
                                </ul>
                              </div>
                            )}
                          </div>
                        )}

                        {expandedSql[ins.insight_id] && ins.verified_sql && (
                          <pre className="p-3 rounded bg-[#1f2937] text-slate-100 text-[11px] font-mono overflow-x-auto">
                            <code>{ins.investigation_sql || ins.verified_sql}</code>
                          </pre>
                        )}
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </>
          )}

          {/* SUBTAB 2: USER-DEFINED NL MONITORS */}
          {subTab === "monitors" && principal.is_owner && (
            <div className="space-y-5">
              <div>
                <h1 className="text-lg font-semibold text-[#262626]">Quy tắc theo dõi riêng của shop (NL Monitors)</h1>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Nhập điều kiện cần theo dõi bằng tiếng Việt. Agent biên dịch 1 lần ra SQL kiểm tra, sau đó tự động chạy trong ~15ms (0 LLM) sau mỗi lần cập nhật dữ liệu và chỉ báo động khi có vi phạm.
                </p>
              </div>

              {/* Compile & Preview Form */}
              <form onSubmit={handleCompileMonitor} className="bg-white border border-[#e5e7eb] rounded-lg p-5 space-y-3">
                <div className="text-xs font-semibold text-[#262626] flex items-center gap-1.5">
                  <Plus className="w-3.5 h-3.5" />
                  <span>Tạo quy tắc theo dõi mới bằng tiếng Việt</span>
                </div>
                <textarea
                  rows={2}
                  required
                  value={condNl}
                  onChange={(e) => setCondNl(e.target.value)}
                  placeholder="Ví dụ: Báo tôi các sản phẩm chưa ngừng kinh doanh nhưng tồn kho thấp hơn mức đặt lại (units_in_stock < reorder_level)"
                  className="w-full p-3 text-xs border border-[#d9d9d9] rounded-md focus:outline-none focus:border-[#1d4ed8]"
                />
                <div className="flex items-center justify-between">
                  <label className="flex items-center gap-2 text-xs text-[#434343]">
                    <input type="checkbox" checked={autoInv} onChange={(e) => setAutoInv(e.target.checked)} />
                    <span>Tự động gọi Agent điều tra nguyên nhân ngay khi quy tắc bị kích hoạt</span>
                  </label>
                  <button
                    type="submit"
                    disabled={compiling || !condNl.trim()}
                    className="px-4 py-1.5 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium disabled:opacity-50"
                  >
                    {compiling ? "Đang biên dịch & chạy thử..." : "Biên dịch sang SQL & Kiểm tra thử"}
                  </button>
                </div>

                {compiled && (
                  <div className="mt-3 pt-4 border-t border-[#f0f0f0] space-y-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <input
                        type="text"
                        value={monName}
                        onChange={(e) => setMonName(e.target.value)}
                        className="flex-1 min-w-[220px] px-3 py-1.5 text-xs font-medium border border-[#d9d9d9] rounded"
                        placeholder="Tên quy tắc"
                      />
                      <span
                        className={`px-2.5 py-1 rounded text-xs font-medium ${
                          compiled.triggered ? "bg-red-50 text-red-700" : "bg-green-50 text-green-700"
                        }`}
                      >
                        {compiled.triggered
                          ? `Đang có ${compiled.match_count} dòng vi phạm (${compiled.elapsed_ms}ms)`
                          : `Hiện chưa có vi phạm (${compiled.elapsed_ms}ms)`}
                      </span>
                    </div>
                    <pre className="p-2.5 rounded bg-[#1f2937] text-slate-100 text-[11px] font-mono overflow-x-auto">
                      <code>{compiled.check_sql}</code>
                    </pre>
                    {compiled.sample_rows.length > 0 && (
                      <div className="overflow-x-auto max-h-40 border border-[#e5e7eb] rounded">
                        <table className="min-w-full text-[11px]">
                          <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                            <tr>
                              {compiled.columns.map((c) => (
                                <th key={c} className="px-2.5 py-1.5 text-left font-mono text-[#434343]">
                                  {c}
                                </th>
                              ))}
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[#f0f0f0]">
                            {compiled.sample_rows.slice(0, 5).map((r, ri) => (
                              <tr key={ri}>
                                {r.map((cell, ci) => (
                                  <td key={ci} className="px-2.5 py-1 whitespace-nowrap">
                                    {cell === null || cell === undefined ? "—" : String(cell)}
                                  </td>
                                ))}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                    <button
                      type="button"
                      onClick={handleSaveCompiledMonitor}
                      className="px-4 py-1.5 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium"
                    >
                      Lưu quy tắc theo dõi (tự chạy sau mỗi lần cập nhật dữ liệu)
                    </button>
                  </div>
                )}
              </form>

              {/* Saved Monitors List */}
              <div className="space-y-3">
                {monitors.length === 0 ? (
                  <div className="bg-white border border-dashed border-[#d9d9d9] rounded-lg p-8 text-center text-xs text-[#8c8c8c]">
                    Chưa có quy tắc theo dõi riêng nào.
                  </div>
                ) : (
                  monitors.map((m) => (
                    <div key={m.monitor_id} className="bg-white border border-[#e5e7eb] rounded-lg p-4 space-y-3">
                      <div className="flex flex-wrap items-start justify-between gap-3">
                        <div className="space-y-1">
                          <div className="flex items-center gap-2">
                            <span
                              className={`px-2 py-0.5 rounded text-[11px] font-medium ${
                                m.last_error
                                  ? "bg-amber-50 text-amber-800"
                                  : m.last_triggered
                                  ? "bg-red-50 text-red-700"
                                  : "bg-green-50 text-green-700"
                              }`}
                            >
                              {m.last_error
                                ? "Lỗi SQL (cần kiểm tra)"
                                : m.last_triggered
                                ? `CẢNH BÁO: ${m.last_match_count} vi phạm`
                                : "Bình thường (0 vi phạm)"}
                            </span>
                            <span className="text-sm font-semibold text-[#262626]">{m.name}</span>
                            {m.last_elapsed_ms !== null && m.last_elapsed_ms !== undefined && (
                              <span className="text-[11px] font-mono text-[#8c8c8c]">{m.last_elapsed_ms} ms</span>
                            )}
                          </div>
                          <p className="text-xs text-[#595959]">{m.condition_nl}</p>
                        </div>

                        <div className="flex items-center gap-1.5">
                          <button
                            type="button"
                            disabled={runningMonId === m.monitor_id}
                            onClick={() => handleRunMonitor(m.monitor_id, false)}
                            className="inline-flex items-center gap-1 px-2.5 py-1 rounded border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs text-[#262626]"
                          >
                            <RefreshCw className={`w-3 h-3 ${runningMonId === m.monitor_id ? "animate-spin" : ""}`} />
                            <span>Kiểm tra</span>
                          </button>
                          {m.last_triggered && (
                            <button
                              type="button"
                              disabled={runningMonId === m.monitor_id}
                              onClick={() => handleRunMonitor(m.monitor_id, true)}
                              className="inline-flex items-center gap-1 px-2.5 py-1 rounded bg-[#1d4ed8] text-white text-xs font-medium"
                            >
                              <Play className="w-3 h-3" />
                              <span>Agent điều tra</span>
                            </button>
                          )}
                          <button
                            type="button"
                            onClick={() => handleDeleteMonitor(m.monitor_id)}
                            className="p-1.5 rounded hover:bg-red-50 text-[#8c8c8c] hover:text-red-700"
                          >
                            <Trash2 className="w-3.5 h-3.5" />
                          </button>
                        </div>
                      </div>

                      {m.last_investigation_summary && (
                        <div className="p-3 rounded border border-blue-200 bg-blue-50/40 text-xs text-[#262626] leading-relaxed">
                          <strong className="text-[#1d4ed8]">Điều tra của Agent: </strong>
                          {m.last_investigation_summary}
                        </div>
                      )}

                      {m.last_triggered && m.last_sample_rows.length > 0 && (
                        <div className="overflow-x-auto max-h-44 border border-[#f0f0f0] rounded">
                          <table className="min-w-full text-[11px]">
                            <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                              <tr>
                                {m.last_columns.map((c) => (
                                  <th key={c} className="px-2.5 py-1.5 text-left font-mono text-[#434343]">
                                    {c}
                                  </th>
                                ))}
                              </tr>
                            </thead>
                            <tbody className="divide-y divide-[#f0f0f0]">
                              {m.last_sample_rows.slice(0, 8).map((r, ri) => (
                                <tr key={ri}>
                                  {r.map((cell, ci) => (
                                    <td key={ci} className="px-2.5 py-1 whitespace-nowrap">
                                      {cell === null || cell === undefined ? "—" : String(cell)}
                                    </td>
                                  ))}
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      )}
                    </div>
                  ))
                )}
              </div>
            </div>
          )}
        </div>
      </main>
    </div>
  );
};
