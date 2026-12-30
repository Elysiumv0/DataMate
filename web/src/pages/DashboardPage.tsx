import React, { useEffect, useState } from "react";
import { Download, Lock, Plus, RefreshCw, Trash2, Zap } from "lucide-react";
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
import type { DashboardPinExecuted, Principal } from "../types/api";
import { downloadTableAsCsv } from "../utils/exportCsv";

interface DashboardPageProps {
  workspaceId: string;
  principal: Principal;
}

export const DashboardPage: React.FC<DashboardPageProps> = ({ workspaceId, principal }) => {
  const [items, setItems] = useState<DashboardPinExecuted[]>([]);
  const [snapshotId, setSnapshotId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [showAdd, setShowAdd] = useState(false);

  const [title, setTitle] = useState("");
  const [sql, setSql] = useState("");
  const [chartType, setChartType] = useState<"kpi" | "bar" | "line" | "table">("bar");
  const [unit, setUnit] = useState("");
  const [errMsg, setErrMsg] = useState<string | null>(null);

  const loadDashboard = async () => {
    setLoading(true);
    setErrMsg(null);
    try {
      const res = await api.listDashboardPins(workspaceId, true);
      setItems(res.pins);
      setSnapshotId(res.active_snapshot_id || null);
    } catch (err) {
      setErrMsg(err instanceof Error ? err.message : "Không tải được Dashboard");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadDashboard();
  }, [workspaceId]);

  const handleAddPin = async (e: React.FormEvent) => {
    e.preventDefault();
    setErrMsg(null);
    try {
      await api.createDashboardPin(workspaceId, {
        title,
        question: title,
        verified_sql: sql,
        chart_type: chartType,
        unit: unit || undefined,
      });
      setTitle("");
      setSql("");
      setUnit("");
      setShowAdd(false);
      await loadDashboard();
    } catch (err) {
      setErrMsg(err instanceof Error ? err.message : "Không thể ghim thẻ SQL");
    }
  };

  const handleDeletePin = async (pinId: string) => {
    await api.deleteDashboardPin(workspaceId, pinId);
    await loadDashboard();
  };

  const fmtNum = (v: unknown) =>
    typeof v === "number" ? new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 }).format(v) : String(v ?? "—");

  return (
    <main className="flex-1 overflow-y-auto bg-[#fafafa] p-6">
      <div className="max-w-6xl mx-auto space-y-5">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div>
            <h1 className="text-lg font-semibold text-[#262626]">Dashboard trực tiếp</h1>
            <p className="text-xs text-[#65676c] mt-0.5 flex items-center gap-1.5">
              <Zap className="w-3.5 h-3.5 text-[#1d4ed8]" />
              <span>
                Chạy thẳng Verified SQL trên DuckDB theo quyền hiện tại (0 LLM call, &lt;100ms)
                {snapshotId ? ` · Snapshot ${snapshotId}` : ""}
              </span>
            </p>
          </div>
          <div className="flex items-center gap-2">
            {(principal.is_owner || principal.ui_can_view_sql) && (
              <button
                type="button"
                onClick={() => setShowAdd((v) => !v)}
                className="flex items-center gap-1.5 px-3 py-1.5 rounded bg-white border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs font-medium text-[#262626]"
              >
                <Plus className="w-3.5 h-3.5" />
                <span>Thêm thẻ SQL</span>
              </button>
            )}
            <button
              type="button"
              onClick={loadDashboard}
              disabled={loading}
              className="flex items-center gap-1.5 px-3 py-1.5 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium disabled:opacity-50"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? "animate-spin" : ""}`} />
              <span>Làm mới tất cả</span>
            </button>
          </div>
        </div>

        {errMsg && (
          <div className="px-4 py-2.5 rounded border border-red-200 bg-red-50 text-xs text-red-700">{errMsg}</div>
        )}

        {showAdd && (
          <form onSubmit={handleAddPin} className="bg-white border border-[#e5e7eb] rounded-lg p-5 space-y-3">
            <div className="text-xs font-semibold text-[#262626]">Tạo thẻ Dashboard từ SQL đọc-duy-nhất</div>
            <div className="grid sm:grid-cols-3 gap-3">
              <div className="sm:col-span-1">
                <label className="block text-[11px] font-medium text-[#595959] mb-1">Tiêu đề thẻ</label>
                <input
                  type="text"
                  required
                  value={title}
                  onChange={(e) => setTitle(e.target.value)}
                  placeholder="Doanh thu theo chi nhánh"
                  className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded"
                />
              </div>
              <div>
                <label className="block text-[11px] font-medium text-[#595959] mb-1">Kiểu hiển thị</label>
                <select
                  value={chartType}
                  onChange={(e) => setChartType(e.target.value as "kpi" | "bar" | "line" | "table")}
                  className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                >
                  <option value="kpi">KPI (1 chỉ số)</option>
                  <option value="bar">Biểu đồ cột</option>
                  <option value="line">Biểu đồ đường</option>
                  <option value="table">Bảng dữ liệu</option>
                </select>
              </div>
              <div>
                <label className="block text-[11px] font-medium text-[#595959] mb-1">Đơn vị (tuỳ chọn)</label>
                <input
                  type="text"
                  value={unit}
                  onChange={(e) => setUnit(e.target.value)}
                  placeholder="VND / đơn / %"
                  className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded"
                />
              </div>
            </div>
            <div>
              <label className="block text-[11px] font-medium text-[#595959] mb-1">SQL (SELECT read-only)</label>
              <textarea
                required
                rows={3}
                value={sql}
                onChange={(e) => setSql(e.target.value)}
                placeholder="SELECT chi_nhanh, SUM(doanh_thu) AS doanh_thu FROM ban_hang GROUP BY chi_nhanh"
                className="w-full p-2.5 text-xs font-mono border border-[#d9d9d9] rounded"
              />
            </div>
            <div className="flex justify-end gap-2">
              <button type="button" onClick={() => setShowAdd(false)} className="px-3 py-1.5 text-xs text-[#595959]">
                Hủy
              </button>
              <button type="submit" className="px-4 py-1.5 rounded bg-[#1d4ed8] text-white text-xs font-medium">
                Lưu thẻ
              </button>
            </div>
          </form>
        )}

        {items.length === 0 && !loading ? (
          <div className="bg-white border border-dashed border-[#d9d9d9] rounded-lg p-12 text-center text-xs text-[#8c8c8c]">
            Chưa có thẻ báo cáo nào được ghim. Hãy đặt câu hỏi ở tab Hỏi đáp rồi bấm &ldquo;Ghim lên Dashboard&rdquo;.
          </div>
        ) : (
          <div className="grid gap-4 md:grid-cols-2">
            {items.map(({ pin, result }) => {
              const chartRows =
                result?.ok && result.columns.length >= 2
                  ? result.rows.slice(0, 20).map((r) => ({
                      label: String(r[0] ?? ""),
                      value: Number(r[1] ?? 0),
                    }))
                  : [];

              return (
                <div key={pin.pin_id} className="bg-white border border-[#e5e7eb] rounded-lg overflow-hidden flex flex-col">
                  <div className="px-4 py-3 border-b border-[#f0f0f0] flex items-center justify-between gap-2">
                    <div className="min-w-0">
                      <h3 className="text-sm font-semibold text-[#262626] truncate">{pin.title}</h3>
                      {result && (
                        <span className="text-[11px] font-mono text-[#8c8c8c]">
                          {result.elapsed_ms} ms · {result.total_rows} dòng
                        </span>
                      )}
                    </div>
                    <div className="flex items-center gap-1 shrink-0">
                      {result?.ok && result.rows.length > 0 && (
                        <button
                          type="button"
                          onClick={() => downloadTableAsCsv(`${pin.pin_id}.csv`, result.columns, result.rows)}
                          title="Xuất CSV"
                          className="p-1.5 rounded hover:bg-[#f5f5f5] text-[#65676c]"
                        >
                          <Download className="w-3.5 h-3.5" />
                        </button>
                      )}
                      {(principal.is_owner || pin.created_by === principal.user_id) && (
                        <button
                          type="button"
                          onClick={() => handleDeletePin(pin.pin_id)}
                          title="Gỡ thẻ"
                          className="p-1.5 rounded hover:bg-red-50 text-[#8c8c8c] hover:text-red-700"
                        >
                          <Trash2 className="w-3.5 h-3.5" />
                        </button>
                      )}
                    </div>
                  </div>

                  <div className="p-4 flex-1">
                    {!result ? (
                      <div className="text-xs text-[#8c8c8c]">Đang tải...</div>
                    ) : !result.ok ? (
                      <div className="p-4 rounded bg-[#fafafa] border border-[#e5e7eb] flex items-start gap-2.5 text-xs text-[#595959]">
                        <Lock className="w-4 h-4 text-amber-600 shrink-0 mt-0.5" />
                        <div>
                          <div className="font-medium text-[#262626]">
                            {result.blocked_by_rbac
                              ? "Thẻ chứa cột bị giới hạn bởi phân quyền (RBAC)"
                              : "Không thể chạy truy vấn trên snapshot hiện tại"}
                          </div>
                          {principal.is_owner && result.error && (
                            <div className="mt-1 font-mono text-[11px] text-red-700">{result.error}</div>
                          )}
                        </div>
                      </div>
                    ) : pin.chart_type === "kpi" && result.rows[0] ? (
                      <div className="py-4">
                        <div className="text-3xl font-bold text-[#262626] tabular-nums">
                          {fmtNum(result.rows[0][result.columns.length - 1])}
                          {pin.unit ? <span className="text-base font-medium text-[#65676c] ml-1.5">{pin.unit}</span> : null}
                        </div>
                      </div>
                    ) : (pin.chart_type === "bar" || pin.chart_type === "line") && chartRows.length > 0 ? (
                      <div className="h-56 w-full">
                        <ResponsiveContainer width="100%" height="100%">
                          {pin.chart_type === "bar" ? (
                            <BarChart data={chartRows}>
                              <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                              <XAxis dataKey="label" tick={{ fontSize: 11, fill: "#595959" }} />
                              <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                              <Tooltip />
                              <Bar dataKey="value" fill="#1d4ed8" radius={[3, 3, 0, 0]} />
                            </BarChart>
                          ) : (
                            <LineChart data={chartRows}>
                              <CartesianGrid strokeDasharray="3 3" stroke="#f0f0f0" />
                              <XAxis dataKey="label" tick={{ fontSize: 11, fill: "#595959" }} />
                              <YAxis tick={{ fontSize: 11, fill: "#595959" }} />
                              <Tooltip />
                              <Line type="monotone" dataKey="value" stroke="#1d4ed8" strokeWidth={2} />
                            </LineChart>
                          )}
                        </ResponsiveContainer>
                      </div>
                    ) : (
                      <div className="overflow-x-auto max-h-60 border border-[#f0f0f0] rounded">
                        <table className="min-w-full text-xs">
                          <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                            <tr>
                              {result.columns.map((c) => (
                                <th key={c} className="px-2.5 py-1.5 text-left font-mono font-medium text-[#434343]">
                                  {c}
                                </th>
                              ))}
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-[#f0f0f0]">
                            {result.rows.slice(0, 15).map((r, ri) => (
                              <tr key={ri}>
                                {r.map((cell, ci) => (
                                  <td key={ci} className="px-2.5 py-1.5 tabular-nums whitespace-nowrap">
                                    {fmtNum(cell)}
                                  </td>
                                ))}
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </main>
  );
};
