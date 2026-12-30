import React, { useEffect, useState } from "react";
import { Check, ClipboardList, Lock, Plus, RefreshCw, Save, Shield, Trash2, Users } from "lucide-react";
import { api } from "../api/client";
import type { AuditEvent, MemberRecord, WorkspaceRBACPolicy } from "../types/api";

interface TeamRbacPageProps {
  workspaceId: string;
  onPolicyApplied: () => void;
}

const ALL_TAGS = [
  { id: "public_ops", label: "Vận hành chung", color: "bg-slate-100 text-slate-700 border-slate-300" },
  { id: "financial_sensitive", label: "Tài chính / Giá vốn", color: "bg-amber-50 text-amber-800 border-amber-300" },
  { id: "pii", label: "PII (SĐT/Địa chỉ)", color: "bg-red-50 text-red-700 border-red-300" },
  { id: "hr_payroll", label: "Lương / Nhân sự", color: "bg-purple-50 text-purple-700 border-purple-300" },
];

export const TeamRbacPage: React.FC<TeamRbacPageProps> = ({ workspaceId, onPolicyApplied }) => {
  const [subTab, setSubTab] = useState<"members" | "columns" | "audit">("members");
  const [members, setMembers] = useState<MemberRecord[]>([]);
  const [policy, setPolicy] = useState<WorkspaceRBACPolicy | null>(null);
  const [auditEvents, setAuditEvents] = useState<AuditEvent[]>([]);
  const [auditFilter, setAuditFilter] = useState("");
  const [savingPolicy, setSavingPolicy] = useState(false);
  const [notice, setNotice] = useState<{ type: "ok" | "err"; text: string } | null>(null);

  // Add member form
  const [email, setEmail] = useState("");
  const [displayName, setDisplayName] = useState("");
  const [password, setPassword] = useState("");
  const [roleId, setRoleId] = useState("operator");
  const [rlsCol, setRlsCol] = useState("chi_nhanh");
  const [rlsValues, setRlsValues] = useState("");
  const [canViewSql, setCanViewSql] = useState(false);

  const loadData = async () => {
    try {
      const [mRes, pRes, aRes] = await Promise.all([
        api.listMembers(workspaceId),
        api.getRbacPolicy(workspaceId),
        api.listAuditLogs(workspaceId, auditFilter || undefined),
      ]);
      setMembers(mRes.members);
      setPolicy(pRes.policy);
      setAuditEvents(aRes.events);
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không tải được cấu hình phân quyền" });
    }
  };

  useEffect(() => {
    loadData();
  }, [workspaceId, auditFilter]);

  const handleAddMember = async (e: React.FormEvent) => {
    e.preventDefault();
    setNotice(null);
    const vals = rlsValues
      .split(",")
      .map((v) => v.trim())
      .filter(Boolean);
    const rowFilters = vals.length > 0 && rlsCol.trim() ? { [rlsCol.trim()]: vals } : {};
    try {
      await api.addMember(workspaceId, {
        email,
        display_name: displayName,
        password,
        role_id: roleId,
        row_filters: rowFilters,
        ui_can_view_sql: canViewSql,
      });
      setEmail("");
      setDisplayName("");
      setPassword("");
      setRlsValues("");
      setNotice({ type: "ok", text: "Đã thêm nhân viên và áp dụng quyền ngay lập tức." });
      await loadData();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không thể thêm nhân viên" });
    }
  };

  const handleDeleteMember = async (userId: string) => {
    setNotice(null);
    try {
      await api.deleteMember(workspaceId, userId);
      await loadData();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không thể xóa thành viên" });
    }
  };

  const toggleColumnTag = (idx: number, tag: string) => {
    if (!policy) return;
    const next = [...policy.classifications];
    const cur = next[idx];
    const has = cur.tags.includes(tag);
    const nextTags = has ? cur.tags.filter((t) => t !== tag) : [...cur.tags, tag];
    next[idx] = { ...cur, tags: nextTags.length > 0 ? nextTags : ["public_ops"] };
    setPolicy({ ...policy, classifications: next });
  };

  const toggleColumnApproved = (idx: number) => {
    if (!policy) return;
    const next = [...policy.classifications];
    const cur = next[idx];
    next[idx] = { ...cur, review_status: cur.review_status === "approved" ? "unreviewed" : "approved" };
    setPolicy({ ...policy, classifications: next });
  };

  const handleSavePolicy = async () => {
    if (!policy) return;
    setSavingPolicy(true);
    setNotice(null);
    try {
      const res = await api.putRbacPolicy(workspaceId, policy);
      setNotice({
        type: "ok",
        text: `Đã cập nhật chính sách (${res.rbac_policy_version}) và rebuild vật lý ${res.roles_materialized.length} DuckDB theo vai trò.`,
      });
      await loadData();
      onPolicyApplied();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Lỗi cập nhật chính sách RBAC" });
    } finally {
      setSavingPolicy(false);
    }
  };

  return (
    <div className="flex flex-1 min-h-0">
      <aside className="w-[272px] shrink-0 bg-[#fafafa] border-r border-[#e5e7eb] p-3 space-y-1">
        <button
          type="button"
          onClick={() => setSubTab("members")}
          className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "members" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <Users className="w-3.5 h-3.5" />
          <span>Nhân viên & RLS ({members.length})</span>
        </button>
        <button
          type="button"
          onClick={() => setSubTab("columns")}
          className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "columns" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <Lock className="w-3.5 h-3.5" />
          <span>Phân loại cột & TBAC</span>
        </button>
        <button
          type="button"
          onClick={() => setSubTab("audit")}
          className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "audit" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <ClipboardList className="w-3.5 h-3.5" />
          <span>Nhật ký kiểm toán (Audit)</span>
        </button>

        <div className="mt-6 pt-4 border-t border-[#e5e7eb] px-2 space-y-2 text-[11px] text-[#65676c]">
          <div className="font-semibold text-[#434343] flex items-center gap-1">
            <Shield className="w-3.5 h-3.5 text-[#1d4ed8]" />
            <span>Nguyên tắc Fail-Closed</span>
          </div>
          <p className="leading-relaxed">
            Mọi cột mới hoặc ở trạng thái <span className="font-mono">unreviewed</span> đều bị ẩn hoàn toàn khỏi file DuckDB vật lý của nhân viên cho tới khi chủ cửa hàng duyệt.
          </p>
        </div>
      </aside>

      <main className="flex-1 overflow-y-auto bg-white p-6">
        <div className="max-w-5xl mx-auto space-y-5">
          {notice && (
            <div
              className={`px-4 py-3 rounded-md border text-xs flex items-center justify-between ${
                notice.type === "ok"
                  ? "bg-green-50 border-green-200 text-green-800"
                  : "bg-red-50 border-red-200 text-red-800"
              }`}
            >
              <span>{notice.text}</span>
              <button type="button" onClick={() => setNotice(null)} className="underline ml-4">
                Đóng
              </button>
            </div>
          )}

          {subTab === "members" && (
            <div className="space-y-6">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">Quản lý thành viên & Phạm vi chi nhánh (RLS)</h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Tạo tài khoản nhân viên, gắn vai trò (owner / analyst / operator) và giới hạn dữ liệu theo từng chi nhánh.
                </p>
              </div>

              {/* Add member form */}
              <form onSubmit={handleAddMember} className="border border-[#e5e7eb] rounded-lg p-5 bg-[#fafafa]/60 space-y-4">
                <div className="text-xs font-semibold text-[#262626] flex items-center gap-1.5">
                  <Plus className="w-3.5 h-3.5" />
                  <span>Thêm tài khoản nhân viên</span>
                </div>
                <div className="grid sm:grid-cols-3 gap-3">
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Email</label>
                    <input
                      type="email"
                      required
                      value={email}
                      onChange={(e) => setEmail(e.target.value)}
                      placeholder="nhanvien@shop.vn"
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Họ tên</label>
                    <input
                      type="text"
                      required
                      value={displayName}
                      onChange={(e) => setDisplayName(e.target.value)}
                      placeholder="Trần Thị B"
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Mật khẩu khởi tạo</label>
                    <input
                      type="password"
                      required
                      minLength={6}
                      value={password}
                      onChange={(e) => setPassword(e.target.value)}
                      placeholder="Tối thiểu 6 ký tự"
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                </div>
                <div className="grid sm:grid-cols-3 gap-3">
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Vai trò (Role)</label>
                    <select
                      value={roleId}
                      onChange={(e) => setRoleId(e.target.value)}
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    >
                      <option value="operator">operator (Chỉ xem vận hành chung)</option>
                      <option value="analyst">analyst (Vận hành + Tài chính/Giá vốn)</option>
                      <option value="owner">owner (Toàn quyền quản trị)</option>
                    </select>
                  </div>
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Cột lọc RLS (tuỳ chọn)</label>
                    <input
                      type="text"
                      value={rlsCol}
                      onChange={(e) => setRlsCol(e.target.value)}
                      placeholder="chi_nhanh"
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                    />
                  </div>
                  <div>
                    <label className="block text-[11px] font-medium text-[#595959] mb-1">Giá trị cho phép (cách dấu phẩy)</label>
                    <input
                      type="text"
                      value={rlsValues}
                      onChange={(e) => setRlsValues(e.target.value)}
                      placeholder="CN_HN, CN_DN (để trống = tất cả)"
                      className="w-full px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                    />
                  </div>
                </div>
                <div className="flex items-center justify-between pt-1">
                  <label className="flex items-center gap-2 text-xs text-[#434343]">
                    <input type="checkbox" checked={canViewSql} onChange={(e) => setCanViewSql(e.target.checked)} />
                    <span>Cho phép xem mã SQL kiểm chứng trên giao diện</span>
                  </label>
                  <button
                    type="submit"
                    className="px-4 py-1.5 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium"
                  >
                    Thêm thành viên
                  </button>
                </div>
              </form>

              {/* Members table */}
              <div className="border border-[#e5e7eb] rounded-lg overflow-hidden">
                <table className="min-w-full text-xs">
                  <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                    <tr>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Thành viên</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Vai trò</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Bộ lọc dòng (RLS)</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Xem SQL</th>
                      <th className="px-3 py-2.5 text-right font-medium text-[#595959]">Thao tác</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#f0f0f0]">
                    {members.map((m) => (
                      <tr key={m.user_id}>
                        <td className="px-3 py-2.5">
                          <div className="font-medium text-[#262626]">{m.display_name}</div>
                          <div className="text-[11px] text-[#8c8c8c] font-mono">{m.email}</div>
                        </td>
                        <td className="px-3 py-2.5">
                          <span className="px-2 py-0.5 rounded bg-[#f5f5f5] border border-[#e5e7eb] font-mono text-[#434343]">
                            {m.role_id}
                          </span>
                        </td>
                        <td className="px-3 py-2.5 font-mono text-[11px] text-[#595959]">
                          {Object.keys(m.row_filters || {}).length > 0
                            ? Object.entries(m.row_filters)
                                .map(([k, v]) => `${k} IN (${v.join(", ")})`)
                                .join(" ; ")
                            : "Toàn bộ"}
                        </td>
                        <td className="px-3 py-2.5">{m.ui_can_view_sql ? "Có" : "Ẩn"}</td>
                        <td className="px-3 py-2.5 text-right">
                          {!m.is_owner && (
                            <button
                              type="button"
                              onClick={() => handleDeleteMember(m.user_id)}
                              className="p-1.5 rounded hover:bg-red-50 text-[#8c8c8c] hover:text-red-700"
                              title="Xóa thành viên"
                            >
                              <Trash2 className="w-3.5 h-3.5" />
                            </button>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {subTab === "columns" && policy && (
            <div className="space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h2 className="text-base font-semibold text-[#262626]">
                    Ma trận Phân loại Độ nhạy Cột (Policy: {policy.policy_version})
                  </h2>
                  <p className="text-xs text-[#65676c] mt-0.5">
                    Chọn nhãn độ nhạy và duyệt từng cột. Khi bấm Lưu, hệ thống sẽ build lại file DuckDB riêng cho từng vai trò và chạy đối soát tự động.
                  </p>
                </div>
                <button
                  type="button"
                  disabled={savingPolicy}
                  onClick={handleSavePolicy}
                  className="flex items-center gap-1.5 px-4 py-2 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium disabled:opacity-50"
                >
                  <Save className="w-3.5 h-3.5" />
                  <span>{savingPolicy ? "Đang rebuild Role DB..." : "Lưu & Áp dụng phân quyền"}</span>
                </button>
              </div>

              <div className="border border-[#e5e7eb] rounded-lg overflow-hidden">
                <table className="min-w-full text-xs">
                  <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                    <tr>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Bảng</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Cột</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Nhãn độ nhạy (TBAC)</th>
                      <th className="px-3 py-2.5 text-left font-medium text-[#595959]">Trạng thái duyệt</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#f0f0f0]">
                    {policy.classifications.map((c, idx) => (
                      <tr key={`${c.table_name}.${c.column_name}`}>
                        <td className="px-3 py-2.5 font-mono text-[#595959]">{c.table_name}</td>
                        <td className="px-3 py-2.5 font-mono font-medium text-[#262626]">{c.column_name}</td>
                        <td className="px-3 py-2.5">
                          <div className="flex flex-wrap gap-1.5">
                            {ALL_TAGS.map((tag) => {
                              const active = c.tags.includes(tag.id);
                              return (
                                <button
                                  key={tag.id}
                                  type="button"
                                  onClick={() => toggleColumnTag(idx, tag.id)}
                                  className={`px-2 py-0.5 rounded border text-[11px] transition-opacity ${
                                    active ? `${tag.color} font-medium` : "bg-white border-[#e5e7eb] text-[#8c8c8c] opacity-60 hover:opacity-100"
                                  }`}
                                >
                                  {tag.label}
                                </button>
                              );
                            })}
                          </div>
                        </td>
                        <td className="px-3 py-2.5">
                          <button
                            type="button"
                            onClick={() => toggleColumnApproved(idx)}
                            className={`inline-flex items-center gap-1 px-2.5 py-1 rounded border text-[11px] font-medium ${
                              c.review_status === "approved"
                                ? "bg-green-50 border-green-300 text-green-800"
                                : "bg-amber-50 border-amber-300 text-amber-800"
                            }`}
                          >
                            {c.review_status === "approved" && <Check className="w-3 h-3" />}
                            <span>{c.review_status === "approved" ? "Đã duyệt" : "Chưa duyệt (Ẩn)"}</span>
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {subTab === "audit" && (
            <div className="space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h2 className="text-base font-semibold text-[#262626]">Nhật ký kiểm toán (Audit Log)</h2>
                  <p className="text-xs text-[#65676c] mt-0.5">
                    Ghi nhận toàn bộ lịch sử đăng nhập, truy vấn, chạy SQL trực tiếp, thay đổi phân quyền và cảnh báo bị chặn quyền.
                  </p>
                </div>
                <div className="flex items-center gap-2">
                  <select
                    value={auditFilter}
                    onChange={(e) => setAuditFilter(e.target.value)}
                    className="px-2.5 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                  >
                    <option value="">Tất cả hành động</option>
                    <option value="query">query</option>
                    <option value="sql_execute">sql_execute</option>
                    <option value="dashboard_refresh">dashboard_refresh</option>
                    <option value="rbac_policy_update">rbac_policy_update</option>
                    <option value="mart_save">mart_save</option>
                    <option value="auth_login">auth_login</option>
                  </select>
                  <button
                    type="button"
                    onClick={loadData}
                    className="p-1.5 rounded border border-[#d9d9d9] hover:bg-[#fafafa] text-[#434343]"
                  >
                    <RefreshCw className="w-3.5 h-3.5" />
                  </button>
                </div>
              </div>

              <div className="border border-[#e5e7eb] rounded-lg overflow-x-auto">
                <table className="min-w-full text-xs">
                  <thead className="bg-[#fafafa] border-b border-[#e5e7eb]">
                    <tr>
                      <th className="px-3 py-2 text-left font-medium text-[#595959]">Thời gian</th>
                      <th className="px-3 py-2 text-left font-medium text-[#595959]">Người dùng / Vai trò</th>
                      <th className="px-3 py-2 text-left font-medium text-[#595959]">Hành động</th>
                      <th className="px-3 py-2 text-left font-medium text-[#595959]">Trạng thái</th>
                      <th className="px-3 py-2 text-left font-medium text-[#595959]">Chi tiết</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#f0f0f0]">
                    {auditEvents.map((ev) => (
                      <tr key={ev.event_id}>
                        <td className="px-3 py-2 text-[#8c8c8c] whitespace-nowrap">
                          {new Date(ev.created_at).toLocaleString("vi-VN")}
                        </td>
                        <td className="px-3 py-2 font-mono whitespace-nowrap">
                          {ev.user_id} <span className="text-[#8c8c8c]">({ev.role_id})</span>
                        </td>
                        <td className="px-3 py-2 font-mono text-[#434343]">{ev.action}</td>
                        <td className="px-3 py-2">
                          <span
                            className={`px-2 py-0.5 rounded font-medium ${
                              ev.status === "ok"
                                ? "bg-green-50 text-green-700"
                                : ev.status === "denied"
                                ? "bg-amber-50 text-amber-800"
                                : "bg-red-50 text-red-700"
                            }`}
                          >
                            {ev.status}
                          </span>
                        </td>
                        <td className="px-3 py-2 text-[#262626] max-w-md truncate">{ev.summary}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </div>
      </main>
    </div>
  );
};
