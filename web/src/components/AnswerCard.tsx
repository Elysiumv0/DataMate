import React, { useEffect, useMemo, useState } from "react";
import {
  AlertTriangle,
  BarChart3,
  BookmarkCheck,
  Check,
  ChevronDown,
  ChevronRight,
  Code2,
  Copy,
  Download,
  FileText,
  HelpCircle,
  Pin,
  Play,
  ThumbsDown,
  ThumbsUp,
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
import type { AgentResponse, ChartSpec, DirectSQLResult, Principal, StreamStep } from "../types/api";
import { downloadTableAsCsv } from "../utils/exportCsv";

interface AnswerCardProps {
  question: string;
  response: AgentResponse | null;
  steps: StreamStep[];
  loading: boolean;
  principal: Principal;
  onClarify?: (clarificationId: string, option: string, scope: "session_only" | "workspace_default") => void;
  onFeedback?: (turnId: string, rating: "up" | "down", promoteVqr: boolean) => Promise<void>;
}

function formatScalar(val: unknown, unit?: string | null, formatted?: string | null): string {
  if (formatted && formatted.trim()) {
    return unit && !formatted.includes(unit) ? `${formatted} ${unit}` : formatted;
  }
  if (typeof val === "number") {
    const numStr = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(val);
    return unit ? `${numStr} ${unit}` : numStr;
  }
  if (val === null || val === undefined) return "—";
  return unit ? `${String(val)} ${unit}` : String(val);
}

function extractChartData(resp: AgentResponse | null): { title: string; rows: Record<string, unknown>[]; xKey: string; yKey: string } | null {
  if (!resp) return null;
  const spec: ChartSpec | undefined = resp.analysis?.charts?.[0];
  if (spec) {
    const rows = (spec.data || spec.series || []) as Record<string, unknown>[];
    if (rows.length >= 2) {
      const keys = Object.keys(rows[0]);
      const xKey = spec.x_key || keys[0];
      const yKey = spec.y_key || keys.find((k) => k !== xKey && typeof rows[0][k] === "number") || keys[1];
      if (xKey && yKey) {
        return { title: spec.title || "Biểu đồ dữ liệu", rows, xKey, yKey };
      }
    }
  }
  if (resp.answer?.value_type === "table" && resp.answer.value && typeof resp.answer.value === "object") {
    const tbl = resp.answer.value as { columns?: string[]; rows?: unknown[][] };
    if (tbl.columns && tbl.rows && tbl.columns.length >= 2 && tbl.rows.length >= 2) {
      const numColIdx = tbl.columns.findIndex((_, idx) => idx > 0 && typeof tbl.rows![0][idx] === "number");
      if (numColIdx > 0) {
        const xKey = tbl.columns[0];
        const yKey = tbl.columns[numColIdx];
        const rows = tbl.rows.slice(0, 20).map((r) => ({ [xKey]: String(r[0] ?? ""), [yKey]: Number(r[numColIdx] ?? 0) }));
        return { title: `${yKey} theo ${xKey}`, rows, xKey, yKey };
      }
    }
  }
  return null;
}

export const AnswerCard: React.FC<AnswerCardProps> = ({
  question,
  response,
  steps,
  loading,
  principal,
  onClarify,
  onFeedback,
}) => {
  const [innerTab, setInnerTab] = useState<"answer" | "chart" | "sql">("answer");
  const [chartType, setChartType] = useState<"bar" | "line">("bar");
  const [stepsOpen, setStepsOpen] = useState(false);
  const [copiedSql, setCopiedSql] = useState(false);
  const [clarifyScope, setClarifyScope] = useState<"session_only" | "workspace_default">("session_only");
  const [feedbackSent, setFeedbackSent] = useState<"up" | "down" | "vqr" | null>(null);
  const [pinnedState, setPinnedState] = useState<"idle" | "saving" | "done">("idle");

  // Inline SQL Re-run (DataLine pattern)
  const sqlCode = principal.ui_can_view_sql ? response?.evidence?.code || null : null;
  const [editableSql, setEditableSql] = useState(sqlCode || "");
  const [sqlRunning, setSqlRunning] = useState(false);
  const [sqlRunResult, setSqlRunResult] = useState<DirectSQLResult | null>(null);
  const [sqlRunErr, setSqlRunErr] = useState<string | null>(null);

  useEffect(() => {
    setEditableSql(sqlCode || "");
  }, [sqlCode]);

  const chartPayload = useMemo(() => extractChartData(response), [response]);

  const answerTable = useMemo(() => {
    if (response?.answer?.value_type === "table" && response.answer.value && typeof response.answer.value === "object") {
      const tbl = response.answer.value as { columns?: string[]; rows?: unknown[][] };
      if (tbl.columns && tbl.rows) return { columns: tbl.columns, rows: tbl.rows };
    }
    return null;
  }, [response]);

  const copySql = () => {
    if (!editableSql) return;
    navigator.clipboard.writeText(editableSql);
    setCopiedSql(true);
    setTimeout(() => setCopiedSql(false), 1500);
  };

  const handleRunSql = async () => {
    if (!editableSql.trim() || !response) return;
    setSqlRunning(true);
    setSqlRunErr(null);
    try {
      const res = await api.executeDirectSql(response.workspace_id, editableSql, 100);
      setSqlRunResult(res);
    } catch (err) {
      setSqlRunErr(err instanceof Error ? err.message : "Lỗi thực thi SQL");
    } finally {
      setSqlRunning(false);
    }
  };

  const handlePinToDashboard = async () => {
    if (!response || !editableSql.trim()) return;
    setPinnedState("saving");
    try {
      const inferredType: "kpi" | "bar" | "table" =
        chartPayload ? "bar" : response.answer?.value_type === "table" ? "table" : "kpi";
      await api.createDashboardPin(response.workspace_id, {
        title: question.slice(0, 120),
        question,
        verified_sql: editableSql,
        chart_type: inferredType,
        unit: response.answer?.unit || undefined,
      });
      setPinnedState("done");
    } catch {
      setPinnedState("idle");
    }
  };

  const triggerFeedback = async (rating: "up" | "down", promoteVqr = false) => {
    if (!onFeedback || !response?.turn_id) return;
    await onFeedback(response.turn_id, rating, promoteVqr);
    setFeedbackSent(promoteVqr ? "vqr" : rating);
  };

  return (
    <div className="bg-white border border-[#e5e7eb] rounded-lg overflow-hidden shadow-[0_1px_2px_rgba(0,0,0,0.03)]">
      <div className="px-5 py-3.5 border-b border-[#f0f0f0] bg-[#fafafa]/70 flex items-start justify-between gap-4">
        <h3 className="text-[15px] font-semibold text-[#262626] leading-snug">{question}</h3>
        {response?.period?.label && (
          <span className="shrink-0 text-[11px] font-mono px-2 py-0.5 rounded bg-white border border-[#d9d9d9] text-[#595959]">
            {response.period.label}
          </span>
        )}
      </div>

      {(steps.length > 0 || loading) && (
        <div className="border-b border-[#f0f0f0] px-5 py-2 bg-white">
          <button
            type="button"
            onClick={() => setStepsOpen((v) => !v)}
            className="flex items-center gap-1.5 text-xs text-[#65676c] hover:text-[#262626]"
          >
            {stepsOpen ? <ChevronDown className="w-3.5 h-3.5" /> : <ChevronRight className="w-3.5 h-3.5" />}
            <span>
              {loading
                ? `Đang xử lý (${steps[steps.length - 1]?.detail || "khởi tạo truy vấn"})...`
                : `Quá trình thực thi (${steps.length} bước)`}
            </span>
          </button>
          {stepsOpen && (
            <div className="mt-2 pl-5 space-y-1 text-xs font-mono text-[#65676c]">
              {steps.map((s, idx) => (
                <div key={idx} className="flex items-center gap-2">
                  <span className="text-[#8c8c8c]">{idx + 1}.</span>
                  <span>{s.detail}</span>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {loading && !response && (
        <div className="px-5 py-6 text-sm text-[#8c8c8c] flex items-center gap-2.5">
          <span className="inline-block w-2 h-2 rounded-full bg-[#1d4ed8] animate-pulse" />
          <span>Đang truy vấn dữ liệu và kiểm chứng kết quả...</span>
        </div>
      )}

      {response && (
        <>
          <div className="px-5 pt-3 border-b border-[#f0f0f0] flex items-center justify-between">
            <div className="flex items-center gap-1">
              <button
                type="button"
                onClick={() => setInnerTab("answer")}
                className={`flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-t border-t border-x -mb-px transition-colors ${
                  innerTab === "answer"
                    ? "bg-white border-[#e5e7eb] text-[#1d4ed8]"
                    : "bg-transparent border-transparent text-[#65676c] hover:text-[#262626]"
                }`}
              >
                <FileText className="w-3.5 h-3.5" />
                <span>Kết quả</span>
              </button>
              {chartPayload && (
                <button
                  type="button"
                  onClick={() => setInnerTab("chart")}
                  className={`flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-t border-t border-x -mb-px transition-colors ${
                    innerTab === "chart"
                      ? "bg-white border-[#e5e7eb] text-[#1d4ed8]"
                      : "bg-transparent border-transparent text-[#65676c] hover:text-[#262626]"
                  }`}
                >
                  <BarChart3 className="w-3.5 h-3.5" />
                  <span>Biểu đồ</span>
                </button>
              )}
              {sqlCode && (
                <button
                  type="button"
                  onClick={() => setInnerTab("sql")}
                  className={`flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium rounded-t border-t border-x -mb-px transition-colors ${
                    innerTab === "sql"
                      ? "bg-white border-[#e5e7eb] text-[#1d4ed8]"
                      : "bg-transparent border-transparent text-[#65676c] hover:text-[#262626]"
                  }`}
                >
                  <Code2 className="w-3.5 h-3.5" />
                  <span>SQL & Chạy lại</span>
                </button>
              )}
            </div>

            <div className="flex items-center gap-1.5 pb-1.5">
              {answerTable && (
                <button
                  type="button"
                  onClick={() => downloadTableAsCsv("ket_qua_datamate.csv", answerTable.columns, answerTable.rows)}
                  className="inline-flex items-center gap-1 px-2 py-0.5 rounded border border-[#d9d9d9] bg-white hover:border-[#1d4ed8] text-[11px] text-[#434343]"
                >
                  <Download className="w-3 h-3" />
                  <span>Xuất CSV</span>
                </button>
              )}
              {response.evidence?.tables_used?.map((t) => (
                <span key={t} className="hidden sm:inline text-[11px] font-mono px-1.5 py-0.5 rounded bg-[#f5f5f5] text-[#595959]">
                  {t}
                </span>
              ))}
            </div>
          </div>

          <div className="px-5 py-4">
            {innerTab === "answer" && (
              <div className="space-y-4">
                {response.status === "clarification_required" && response.clarification && (
                  <div className="border border-amber-200 bg-amber-50/60 rounded-md p-4 space-y-3">
                    <div className="flex items-start gap-2 text-amber-900">
                      <HelpCircle className="w-4 h-4 mt-0.5 shrink-0" />
                      <p className="text-sm font-medium">{response.clarification.reason}</p>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {response.clarification.options.map((opt) => (
                        <button
                          key={opt}
                          type="button"
                          onClick={() =>
                            onClarify &&
                            response.clarification?.clarification_id &&
                            onClarify(response.clarification.clarification_id, opt, clarifyScope)
                          }
                          className="px-3 py-1.5 rounded bg-white border border-amber-300 hover:border-[#1d4ed8] text-xs font-medium text-[#262626]"
                        >
                          {opt}
                        </button>
                      ))}
                    </div>
                    {principal.can_approve_workspace_rules && (
                      <label className="flex items-center gap-2 text-xs text-amber-900">
                        <input
                          type="checkbox"
                          checked={clarifyScope === "workspace_default"}
                          onChange={(e) => setClarifyScope(e.target.checked ? "workspace_default" : "session_only")}
                        />
                        <span>Lưu lựa chọn này làm quy tắc mặc định cho toàn cửa hàng</span>
                      </label>
                    )}
                  </div>
                )}

                {response.status === "missing_data" && (
                  <div className="border border-slate-200 bg-slate-50 rounded-md p-4 flex items-start gap-2.5 text-sm text-[#434343]">
                    <AlertTriangle className="w-4 h-4 text-amber-600 mt-0.5 shrink-0" />
                    <div>
                      <p className="font-medium text-[#262626]">Không đủ dữ liệu để trả lời chính xác</p>
                      <p className="mt-1 text-xs text-[#595959]">
                        {response.missing_data_detail?.reason || "Dữ liệu hiện có chưa chứa trường thông tin được hỏi."}
                      </p>
                    </div>
                  </div>
                )}

                {(response.status === "abstained" || response.status === "technical_error") && (
                  <div className="border border-red-200 bg-red-50/50 rounded-md p-4 text-sm text-red-900">
                    {response.abstain_reason || response.answer_text || "Không thể hoàn tất câu trả lời."}
                  </div>
                )}

                {response.status === "answered" && response.answer && (
                  <>
                    {answerTable ? (
                      <div className="overflow-x-auto border border-[#e5e7eb] rounded">
                        <table className="min-w-full text-xs">
                          <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                            <tr>
                              {answerTable.columns.map((c) => (
                                <th key={c} className="px-3 py-2 text-left font-semibold text-[#434343] whitespace-nowrap">
                                  {c}
                                </th>
                              ))}
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[#f0f0f0]">
                            {answerTable.rows.slice(0, 50).map((row, ri) => (
                              <tr key={ri} className={ri % 2 === 1 ? "bg-[#fafafa]/60" : "bg-white"}>
                                {row.map((cell, ci) => (
                                  <td key={ci} className="px-3 py-2 text-[#262626] tabular-nums whitespace-nowrap">
                                    {typeof cell === "number"
                                      ? new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(cell)
                                      : String(cell ?? "—")}
                                  </td>
                                ))}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    ) : Array.isArray(response.answer.value) ? (
                      <ul className="list-disc pl-5 text-sm text-[#262626] space-y-1">
                        {response.answer.value.map((item, idx) => (
                          <li key={idx}>{String(item)}</li>
                        ))}
                      </ul>
                    ) : (
                      <div className="inline-flex flex-col px-4 py-3 rounded-md bg-[#fafafa] border border-[#e5e7eb]">
                        <span className="text-[11px] uppercase tracking-wider text-[#8c8c8c] font-medium">
                          Giá trị kết quả
                        </span>
                        <span className="text-2xl font-bold text-[#262626] tabular-nums mt-0.5">
                          {formatScalar(response.answer.value, response.answer.unit, response.answer.formatted)}
                        </span>
                      </div>
                    )}
                  </>
                )}

                {response.answer_text && (
                  <p className="text-sm text-[#262626] leading-relaxed whitespace-pre-line">{response.answer_text}</p>
                )}

                {response.analysis && (
                  <div className="space-y-3">
                    <p className="text-sm text-[#262626] leading-relaxed">{response.analysis.executive_summary}</p>
                    {response.analysis.findings && response.analysis.findings.length > 0 && (
                      <div className="grid gap-2.5 sm:grid-cols-2">
                        {response.analysis.findings.map((f, i) => (
                          <div key={i} className="p-3 rounded border border-[#e5e7eb] bg-[#fafafa]/50">
                            <div className="text-xs font-semibold text-[#262626]">{f.title}</div>
                            <p className="text-xs text-[#595959] mt-1 leading-relaxed">{f.detail}</p>
                          </div>
                        ))}
                      </div>
                    )}
                    {response.analysis.data_limitations && response.analysis.data_limitations.length > 0 && (
                      <div className="text-xs text-[#8c8c8c] border-t border-[#f0f0f0] pt-2">
                        Lưu ý dữ liệu: {response.analysis.data_limitations.join(" · ")}
                      </div>
                    )}
                  </div>
                )}
              </div>
            )}

            {innerTab === "chart" && chartPayload && (
              <div className="space-y-3">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-medium text-[#434343]">{chartPayload.title}</span>
                  <div className="flex items-center gap-1 border border-[#d9d9d9] rounded p-0.5 text-xs">
                    <button
                      type="button"
                      onClick={() => setChartType("bar")}
                      className={`px-2 py-0.5 rounded ${chartType === "bar" ? "bg-[#262626] text-white" : "text-[#595959]"}`}
                    >
                      Cột
                    </button>
                    <button
                      type="button"
                      onClick={() => setChartType("line")}
                      className={`px-2 py-0.5 rounded ${chartType === "line" ? "bg-[#262626] text-white" : "text-[#595959]"}`}
                    >
                      Đường
                    </button>
                  </div>
                </div>
                <div className="h-64 w-full border border-[#f0f0f0] rounded p-2">
                  <ResponsiveContainer width="100%" height="100%">
                    {chartType === "bar" ? (
                      <BarChart data={chartPayload.rows}>
                        <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                        <XAxis dataKey={chartPayload.xKey} tick={{ fontSize: 11, fill: "#595959" }} />
                        <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                        <Tooltip />
                        <Bar dataKey={chartPayload.yKey} fill="#1d4ed8" radius={[3, 3, 0, 0]} />
                      </BarChart>
                    ) : (
                      <LineChart data={chartPayload.rows}>
                        <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                        <XAxis dataKey={chartPayload.xKey} tick={{ fontSize: 11, fill: "#595959" }} />
                        <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                        <Tooltip />
                        <Line type="monotone" dataKey={chartPayload.yKey} stroke="#1d4ed8" strokeWidth={2} dot={{ r: 3 }} />
                      </LineChart>
                    )}
                  </ResponsiveContainer>
                </div>
              </div>
            )}

            {/* INLINE EDITABLE SQL & RE-RUN (DataLine pattern, strictly RBAC+RLS enforced) */}
            {innerTab === "sql" && sqlCode && (
              <div className="space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#65676c]">
                  <span>Engine: {response.evidence?.engine} · Có thể chỉnh sửa điều kiện SELECT và chạy lại trực tiếp (0 LLM)</span>
                  <div className="flex items-center gap-1.5">
                    <button
                      type="button"
                      onClick={copySql}
                      className="flex items-center gap-1 px-2 py-1 rounded border border-[#d9d9d9] hover:bg-[#fafafa] text-[#262626]"
                    >
                      {copiedSql ? <Check className="w-3.5 h-3.5 text-green-600" /> : <Copy className="w-3.5 h-3.5" />}
                      <span>{copiedSql ? "Đã chép" : "Chép"}</span>
                    </button>
                    <button
                      type="button"
                      disabled={sqlRunning}
                      onClick={handleRunSql}
                      className="flex items-center gap-1 px-2.5 py-1 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white font-medium disabled:opacity-50"
                    >
                      <Play className="w-3 h-3" />
                      <span>{sqlRunning ? "Đang chạy..." : "Chạy lại SQL"}</span>
                    </button>
                  </div>
                </div>
                <textarea
                  value={editableSql}
                  onChange={(e) => setEditableSql(e.target.value)}
                  rows={5}
                  spellCheck={false}
                  className="w-full p-3 rounded bg-[#1f2937] text-slate-100 text-xs font-mono leading-relaxed focus:outline-none focus:ring-2 focus:ring-[#1d4ed8]"
                />
                {sqlRunErr && (
                  <div className="text-xs text-red-700 bg-red-50 border border-red-200 rounded px-3 py-2">{sqlRunErr}</div>
                )}
                {sqlRunResult && sqlRunResult.ok && (
                  <div className="space-y-2">
                    <div className="flex items-center justify-between text-[11px] text-[#595959]">
                      <span>
                        Trả về {sqlRunResult.rows.length} / {sqlRunResult.total_rows} dòng ({sqlRunResult.elapsed_ms} ms)
                      </span>
                      <button
                        type="button"
                        onClick={() => downloadTableAsCsv("sql_rerun.csv", sqlRunResult.columns, sqlRunResult.rows)}
                        className="inline-flex items-center gap-1 text-[#1d4ed8] hover:underline"
                      >
                        <Download className="w-3 h-3" />
                        <span>Xuất CSV</span>
                      </button>
                    </div>
                    <div className="overflow-x-auto border border-[#e5e7eb] rounded max-h-60">
                      <table className="min-w-full text-xs">
                        <thead className="bg-[#fafafa] border-b border-[#e5e7eb] sticky top-0">
                          <tr>
                            {sqlRunResult.columns.map((c) => (
                              <th key={c} className="px-2.5 py-1.5 text-left font-mono font-medium text-[#434343]">
                                {c}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-[#f0f0f0]">
                          {sqlRunResult.rows.map((r, ri) => (
                            <tr key={ri}>
                              {r.map((cell, ci) => (
                                <td key={ci} className="px-2.5 py-1.5 tabular-nums whitespace-nowrap">
                                  {cell === null || cell === undefined ? "—" : String(cell)}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>

          {/* Footer Action Row: Feedback, Pin to Dashboard & Save to VQR */}
          {response.status === "answered" && (
            <div className="px-5 py-2.5 border-t border-[#f0f0f0] bg-[#fafafa]/50 flex flex-wrap items-center justify-between gap-2 text-xs text-[#65676c]">
              <div className="flex items-center gap-2">
                {response.turn_id && onFeedback && (
                  <>
                    <button
                      type="button"
                      disabled={feedbackSent !== null}
                      onClick={() => triggerFeedback("up", false)}
                      className={`flex items-center gap-1 px-2 py-1 rounded border transition-colors ${
                        feedbackSent === "up"
                          ? "border-green-300 bg-green-50 text-green-700"
                          : "border-[#e5e7eb] bg-white hover:border-[#bfbfbf]"
                      }`}
                    >
                      <ThumbsUp className="w-3.5 h-3.5" />
                      <span>Chính xác</span>
                    </button>
                    <button
                      type="button"
                      disabled={feedbackSent !== null}
                      onClick={() => triggerFeedback("down", false)}
                      className={`flex items-center gap-1 px-2 py-1 rounded border transition-colors ${
                        feedbackSent === "down"
                          ? "border-red-300 bg-red-50 text-red-700"
                          : "border-[#e5e7eb] bg-white hover:border-[#bfbfbf]"
                      }`}
                    >
                      <ThumbsDown className="w-3.5 h-3.5" />
                      <span>Báo sai</span>
                    </button>
                  </>
                )}
              </div>

              <div className="flex items-center gap-2">
                {sqlCode && (principal.is_owner || principal.ui_can_view_sql) && (
                  <button
                    type="button"
                    disabled={pinnedState !== "idle"}
                    onClick={handlePinToDashboard}
                    className={`flex items-center gap-1.5 px-2.5 py-1 rounded border transition-colors ${
                      pinnedState === "done"
                        ? "border-green-300 bg-green-50 text-green-700"
                        : "border-[#d9d9d9] bg-white hover:border-[#1d4ed8] text-[#262626]"
                    }`}
                  >
                    <Pin className="w-3.5 h-3.5" />
                    <span>{pinnedState === "done" ? "Đã ghim lên Dashboard" : "Ghim lên Dashboard"}</span>
                  </button>
                )}

                {response.turn_id && onFeedback && principal.can_approve_workspace_rules && (
                  <button
                    type="button"
                    disabled={feedbackSent === "vqr"}
                    onClick={() => triggerFeedback("up", true)}
                    className={`flex items-center gap-1.5 px-2.5 py-1 rounded border transition-colors ${
                      feedbackSent === "vqr"
                        ? "border-blue-300 bg-blue-50 text-[#1d4ed8]"
                        : "border-[#d9d9d9] bg-white hover:border-[#1d4ed8] text-[#262626]"
                    }`}
                  >
                    <BookmarkCheck className="w-3.5 h-3.5" />
                    <span>{feedbackSent === "vqr" ? "Đã lưu VQR" : "Lưu VQR"}</span>
                  </button>
                )}
              </div>
            </div>
          )}
        </>
      )}
    </div>
  );
};
