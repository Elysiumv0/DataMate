import React, { useEffect, useState } from "react";
import { AlertTriangle, BookOpen, CheckCircle2, FileCode2, Plus, RefreshCw, Save, Trash2 } from "lucide-react";
import { api } from "../api/client";
import type { TrustedAsset, VqrDriftResult, WorkspaceProfile } from "../types/api";

interface KnowledgePageProps {
  workspaceId: string;
}

export const KnowledgePage: React.FC<KnowledgePageProps> = ({ workspaceId }) => {
  const [subTab, setSubTab] = useState<"rules" | "vqr">("rules");
  const [profile, setProfile] = useState<WorkspaceProfile | null>(null);
  const [rulesText, setRulesText] = useState("");
  const [excludeCancel, setExcludeCancel] = useState(true);
  const [excludeReturn, setExcludeReturn] = useState(true);
  const [rankingMetric, setRankingMetric] = useState("quantity_base_unit");

  const [assets, setAssets] = useState<TrustedAsset[]>([]);
  const [driftResults, setDriftResults] = useState<Record<string, VqrDriftResult>>({});
  const [checkingDrift, setCheckingDrift] = useState(false);

  const [newQ, setNewQ] = useState("");
  const [newSql, setNewSql] = useState("");
  const [newDomain, setNewDomain] = useState("revenue_sales");
  const [notice, setNotice] = useState<{ type: "ok" | "err"; text: string } | null>(null);

  const loadAll = async () => {
    try {
      const [pRes, vRes] = await Promise.all([
        api.getKnowledgeProfile(workspaceId),
        api.listVqrAssets(workspaceId),
      ]);
      setProfile(pRes.profile);
      setRulesText((pRes.profile.business_rules || []).join("\n"));
      setExcludeCancel(pRes.profile.exclude_cancelled_orders);
      setExcludeReturn(pRes.profile.exclude_returned_orders);
      setRankingMetric(pRes.profile.default_ranking_metric || "quantity_base_unit");
      setAssets(vRes.assets);
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Không tải được kho tri thức" });
    }
  };

  useEffect(() => {
    loadAll();
  }, [workspaceId]);

  const handleSaveProfile = async (e: React.FormEvent) => {
    e.preventDefault();
    setNotice(null);
    const rules = rulesText
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);
    try {
      const res = await api.putKnowledgeProfile(workspaceId, {
        business_rules: rules,
        default_ranking_metric: rankingMetric,
        exclude_cancelled_orders: excludeCancel,
        exclude_returned_orders: excludeReturn,
      });
      setProfile(res.profile);
      setNotice({ type: "ok", text: `Đã lưu hợp đồng ngữ nghĩa (${res.profile.profile_version}).` });
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Lỗi lưu quy tắc nghiệp vụ" });
    }
  };

  const handleAddVqr = async (e: React.FormEvent) => {
    e.preventDefault();
    setNotice(null);
    try {
      await api.createVqrAsset(workspaceId, {
        question_pattern: newQ,
        verified_sql: newSql,
        domain: newDomain,
        required_tags: ["public_ops"],
      });
      setNewQ("");
      setNewSql("");
      setNotice({ type: "ok", text: "Đã thêm câu hỏi chuẩn vào kho VQR." });
      await loadAll();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "SQL không hợp lệ" });
    }
  };

  const handleDeleteVqr = async (assetId: string) => {
    await api.deleteVqrAsset(workspaceId, assetId);
    await loadAll();
  };

  const handleCheckDrift = async () => {
    setCheckingDrift(true);
    setNotice(null);
    try {
      const res = await api.checkVqrDrift(workspaceId);
      const map: Record<string, VqrDriftResult> = {};
      res.results.forEach((r) => {
        map[r.asset_id] = r;
      });
      setDriftResults(map);
      setNotice({
        type: res.broken === 0 ? "ok" : "err",
        text: `Đã kiểm tra ${res.checked} câu VQR trên snapshot mới nhất: ${res.passed} hợp lệ, ${res.broken} bị ảnh hưởng bởi thay đổi schema.`,
      });
      await loadAll();
    } catch (err) {
      setNotice({ type: "err", text: err instanceof Error ? err.message : "Kiểm tra drift thất bại" });
    } finally {
      setCheckingDrift(false);
    }
  };

  return (
    <div className="flex flex-1 min-h-0">
      <aside className="w-[272px] shrink-0 bg-[#fafafa] border-r border-[#e5e7eb] p-3 space-y-1">
        <button
          type="button"
          onClick={() => setSubTab("rules")}
          className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "rules" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <BookOpen className="w-3.5 h-3.5" />
          <span>Quy tắc nghiệp vụ</span>
        </button>
        <button
          type="button"
          onClick={() => setSubTab("vqr")}
          className={`w-full flex items-center gap-2 px-2.5 py-2 rounded text-xs font-medium transition-colors ${
            subTab === "vqr" ? "bg-[#e6f0ff] text-[#1d4ed8]" : "text-[#434343] hover:bg-[#f0f0f0]"
          }`}
        >
          <FileCode2 className="w-3.5 h-3.5" />
          <span>Kho câu hỏi chuẩn VQR ({assets.length})</span>
        </button>
      </aside>

      <main className="flex-1 overflow-y-auto bg-white p-6">
        <div className="max-w-4xl mx-auto space-y-5">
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

          {subTab === "rules" && (
            <form onSubmit={handleSaveProfile} className="space-y-4">
              <div>
                <h2 className="text-base font-semibold text-[#262626]">
                  Từ điển & Quy tắc nghiệp vụ ({profile?.profile_version || "wp-v1"})
                </h2>
                <p className="text-xs text-[#65676c] mt-0.5">
                  Định nghĩa chuẩn các công thức tính của doanh nghiệp (mỗi dòng 1 quy tắc). Agent sẽ tuân thủ tự động ở mọi truy vấn.
                </p>
              </div>

              <div className="grid sm:grid-cols-2 gap-3 p-4 rounded-lg border border-[#e5e7eb] bg-[#fafafa]/50 text-xs">
                <label className="flex items-center gap-2 text-[#262626]">
                  <input type="checkbox" checked={excludeCancel} onChange={(e) => setExcludeCancel(e.target.checked)} />
                  <span>Loại trừ đơn đã huỷ khi tính doanh thu mặc định</span>
                </label>
                <label className="flex items-center gap-2 text-[#262626]">
                  <input type="checkbox" checked={excludeReturn} onChange={(e) => setExcludeReturn(e.target.checked)} />
                  <span>Loại trừ đơn trả hàng khi tính doanh thu mặc định</span>
                </label>
                <div className="sm:col-span-2">
                  <label className="block text-[11px] font-medium text-[#595959] mb-1">
                    Tiêu chí xếp hạng &ldquo;bán chạy nhất&rdquo; mặc định
                  </label>
                  <select
                    value={rankingMetric}
                    onChange={(e) => setRankingMetric(e.target.value)}
                    className="px-3 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                  >
                    <option value="quantity_base_unit">Theo tổng số lượng bán</option>
                    <option value="net_revenue">Theo tổng doanh thu thuần</option>
                    <option value="gross_profit">Theo lợi nhuận gộp</option>
                  </select>
                </div>
              </div>

              <div>
                <label className="block text-xs font-medium text-[#434343] mb-1">
                  Các định nghĩa chỉ số riêng của cửa hàng (mỗi dòng 1 định nghĩa)
                </label>
                <textarea
                  rows={6}
                  value={rulesText}
                  onChange={(e) => setRulesText(e.target.value)}
                  placeholder={"Lợi nhuận gộp = SUM(doanh_thu - gia_von)\nKhách VIP = khách có tổng chi tiêu từ 10.000.000 VND trở lên"}
                  className="w-full p-3 text-xs border border-[#d9d9d9] rounded-lg focus:outline-none focus:border-[#1d4ed8] leading-relaxed"
                />
              </div>

              <button
                type="submit"
                className="inline-flex items-center gap-1.5 px-4 py-2 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium"
              >
                <Save className="w-3.5 h-3.5" />
                <span>Lưu quy tắc nghiệp vụ</span>
              </button>
            </form>
          )}

          {subTab === "vqr" && (
            <div className="space-y-5">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h2 className="text-base font-semibold text-[#262626]">Kho câu hỏi chuẩn (Verified Query Repository)</h2>
                  <p className="text-xs text-[#65676c] mt-0.5">
                    Các cặp Câu hỏi – SQL đã được Owner duyệt. Chạy Kiểm tra Drift sau mỗi lần thay đổi cấu trúc file để phát hiện sớm truy vấn bị vỡ.
                  </p>
                </div>
                <button
                  type="button"
                  disabled={checkingDrift || assets.length === 0}
                  onClick={handleCheckDrift}
                  className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded bg-[#1d4ed8] hover:bg-[#1e40af] text-white text-xs font-medium disabled:opacity-50"
                >
                  <RefreshCw className={`w-3.5 h-3.5 ${checkingDrift ? "animate-spin" : ""}`} />
                  <span>Kiểm tra Drift toàn bộ VQR</span>
                </button>
              </div>

              <form onSubmit={handleAddVqr} className="border border-[#e5e7eb] rounded-lg p-4 bg-[#fafafa]/60 space-y-3">
                <div className="text-xs font-semibold text-[#262626] flex items-center gap-1.5">
                  <Plus className="w-3.5 h-3.5" />
                  <span>Thêm cặp Câu hỏi – SQL chuẩn</span>
                </div>
                <div className="grid sm:grid-cols-3 gap-3">
                  <div className="sm:col-span-2">
                    <input
                      type="text"
                      required
                      value={newQ}
                      onChange={(e) => setNewQ(e.target.value)}
                      placeholder="Mẫu câu hỏi (vd: Tổng doanh thu theo chi nhánh)"
                      className="w-full px-3 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white"
                    />
                  </div>
                  <input
                    type="text"
                    value={newDomain}
                    onChange={(e) => setNewDomain(e.target.value)}
                    placeholder="domain (revenue_sales)"
                    className="px-3 py-1.5 text-xs border border-[#d9d9d9] rounded bg-white font-mono"
                  />
                </div>
                <textarea
                  required
                  rows={3}
                  value={newSql}
                  onChange={(e) => setNewSql(e.target.value)}
                  placeholder="SELECT chi_nhanh, SUM(doanh_thu) FROM ban_hang GROUP BY chi_nhanh"
                  className="w-full p-2.5 text-xs font-mono border border-[#d9d9d9] rounded bg-white"
                />
                <button type="submit" className="px-3.5 py-1.5 rounded bg-[#262626] text-white text-xs font-medium">
                  Lưu vào VQR
                </button>
              </form>

              <div className="space-y-2.5">
                {assets.length === 0 ? (
                  <p className="text-xs text-[#8c8c8c]">Chưa có câu hỏi chuẩn nào trong VQR.</p>
                ) : (
                  assets.map((a) => {
                    const drift = driftResults[a.asset_id];
                    return (
                      <div key={a.asset_id} className="border border-[#e5e7eb] rounded-lg p-4 space-y-2 bg-white">
                        <div className="flex items-start justify-between gap-3">
                          <div>
                            <div className="text-sm font-medium text-[#262626]">{a.question_pattern}</div>
                            <div className="flex items-center gap-2 mt-1 text-[11px] text-[#8c8c8c]">
                              <span className="font-mono px-1.5 py-0.5 rounded bg-[#f5f5f5] text-[#595959]">{a.domain}</span>
                              {a.needs_reverification ? (
                                <span className="inline-flex items-center gap-1 text-amber-700 font-medium">
                                  <AlertTriangle className="w-3 h-3" />
                                  Cần kiểm tra lại (Schema drift)
                                </span>
                              ) : (
                                <span className="inline-flex items-center gap-1 text-green-700 font-medium">
                                  <CheckCircle2 className="w-3 h-3" />
                                  Đã xác thực
                                </span>
                              )}
                            </div>
                          </div>
                          <button
                            type="button"
                            onClick={() => handleDeleteVqr(a.asset_id)}
                            className="p-1.5 rounded hover:bg-red-50 text-[#8c8c8c] hover:text-red-700"
                          >
                            <Trash2 className="w-3.5 h-3.5" />
                          </button>
                        </div>
                        <pre className="p-2.5 rounded bg-[#1f2937] text-slate-100 text-[11px] font-mono overflow-x-auto">
                          <code>{a.verified_sql}</code>
                        </pre>
                        {drift && drift.error && (
                          <div className="text-xs text-red-700 bg-red-50 border border-red-200 rounded px-3 py-1.5">
                            Lỗi kiểm tra drift: {drift.error}
                          </div>
                        )}
                      </div>
                    );
                  })
                )}
              </div>
            </div>
          )}
        </div>
      </main>
    </div>
  );
};
