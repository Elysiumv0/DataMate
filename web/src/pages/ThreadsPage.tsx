import React, { useEffect, useRef, useState } from "react";
import { Calendar, MessageSquare, Plus, Send, Table2, Trash2 } from "lucide-react";
import { api } from "../api/client";
import { AnswerCard } from "../components/AnswerCard";
import type {
  AgentResponse,
  ConversationSummary,
  Principal,
  StreamStep,
  WorkspaceStatus,
} from "../types/api";

interface ThreadItem {
  id: string;
  question: string;
  response: AgentResponse | null;
  steps: StreamStep[];
  loading: boolean;
}

interface ThreadsPageProps {
  workspaceId: string;
  principal: Principal;
  wsStatus: WorkspaceStatus | null;
  defaultAsOfDate: string;
}

export const ThreadsPage: React.FC<ThreadsPageProps> = ({
  workspaceId,
  principal,
  wsStatus,
  defaultAsOfDate,
}) => {
  const [conversations, setConversations] = useState<ConversationSummary[]>([]);
  const [activeConvId, setActiveConvId] = useState<string | null>(null);
  const [items, setItems] = useState<ThreadItem[]>([]);
  const [question, setQuestion] = useState("");
  const [asOfDate, setAsOfDate] = useState(defaultAsOfDate);
  const [busy, setBusy] = useState(false);
  const scrollEndRef = useRef<HTMLDivElement>(null);

  const loadConversations = async () => {
    try {
      const res = await api.listConversations(workspaceId);
      setConversations(res.conversations);
    } catch {
      // ignore initial error
    }
  };

  useEffect(() => {
    loadConversations();
  }, [workspaceId]);

  useEffect(() => {
    scrollEndRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [items.length]);

  const selectConversation = async (convId: string) => {
    setActiveConvId(convId);
    try {
      const res = await api.getConversationTurns(convId);
      const restored: ThreadItem[] = res.turns.map((t) => ({
        id: t.turn_id,
        question: t.question,
        steps: [],
        loading: false,
        response: {
          trace_id: t.trace_id || "",
          workspace_id: workspaceId,
          snapshot_id: wsStatus?.active_snapshot_id || "",
          conversation_id: convId,
          turn_id: t.turn_id,
          status: (t.status as AgentResponse["status"]) || "answered",
          answer_text: t.answer_summary,
          period: t.resolved_period ? { label: t.resolved_period } : null,
          evidence: t.verified_sql
            ? { engine: "duckdb_sql", code: t.verified_sql, tables_used: t.tables_used }
            : t.tables_used.length > 0
            ? { engine: "duckdb_sql", code: "", tables_used: t.tables_used }
            : null,
        },
      }));
      setItems(restored);
    } catch {
      setItems([]);
    }
  };

  const startNewThread = () => {
    setActiveConvId(null);
    setItems([]);
  };

  const handleDeleteConv = async (e: React.MouseEvent, convId: string) => {
    e.stopPropagation();
    await api.deleteConversation(convId);
    if (activeConvId === convId) {
      startNewThread();
    }
    loadConversations();
  };

  const submitQuestion = async (rawQ?: string) => {
    const q = (rawQ ?? question).trim();
    if (!q || busy) return;
    setQuestion("");
    setBusy(true);

    const itemId = `local_${Date.now()}`;
    setItems((prev) => [...prev, { id: itemId, question: q, response: null, steps: [], loading: true }]);

    try {
      await api.streamQuery(
        workspaceId,
        { question: q, as_of_date: asOfDate || undefined, conversation_id: activeConvId },
        {
          onStep: (step) => {
            setItems((prev) =>
              prev.map((it) => (it.id === itemId ? { ...it, steps: [...it.steps, step] } : it))
            );
          },
          onResponse: (resp) => {
            if (resp.conversation_id) {
              setActiveConvId(resp.conversation_id);
            }
            setItems((prev) =>
              prev.map((it) => (it.id === itemId ? { ...it, response: resp, loading: false } : it))
            );
          },
          onError: (msg) => {
            setItems((prev) =>
              prev.map((it) =>
                it.id === itemId
                  ? {
                      ...it,
                      loading: false,
                      response: {
                        trace_id: "",
                        workspace_id: workspaceId,
                        snapshot_id: "",
                        status: "technical_error",
                        answer_text: msg,
                      },
                    }
                  : it
              )
            );
          },
        }
      );
      await loadConversations();
    } finally {
      setBusy(false);
    }
  };

  const handleClarify = async (
    clarificationId: string,
    chosenOption: string,
    scope: "session_only" | "workspace_default"
  ) => {
    if (!activeConvId || busy) return;
    setBusy(true);
    try {
      const res = await api.resumeClarification(activeConvId, {
        clarification_id: clarificationId,
        chosen_option: chosenOption,
        scope,
      });
      setItems((prev) => [
        ...prev,
        {
          id: `clar_${Date.now()}`,
          question: `Xác nhận: ${chosenOption}`,
          response: res.response,
          steps: [],
          loading: false,
        },
      ]);
      await loadConversations();
    } finally {
      setBusy(false);
    }
  };

  const handleFeedback = async (turnId: string, rating: "up" | "down", promoteVqr: boolean) => {
    if (!activeConvId) return;
    await api.submitFeedback(activeConvId, turnId, { rating, promote_to_vqr: promoteVqr });
  };

  const hasTables = (wsStatus?.tables.length || 0) > 0;

  return (
    <div className="flex flex-1 min-h-0">
      {/* Persistent WrenAI-style 272px Left Sider (#fafafa) */}
      <aside className="w-[272px] shrink-0 bg-[#fafafa] border-r border-[#e5e7eb] flex flex-col">
        <div className="p-3 border-b border-[#f0f0f0]">
          <button
            type="button"
            onClick={startNewThread}
            className="w-full flex items-center justify-center gap-1.5 px-3 py-2 rounded bg-white border border-[#d9d9d9] hover:border-[#1d4ed8] text-xs font-medium text-[#262626] shadow-2xs transition-colors"
          >
            <Plus className="w-3.5 h-3.5" />
            <span>Cuộc trò chuyện mới</span>
          </button>
        </div>

        <div className="flex-1 overflow-y-auto px-2 py-3 space-y-1">
          <div className="px-2 pb-1 text-[11px] font-semibold uppercase tracking-wider text-[#8c8c8c]">
            Lịch sử hội thoại
          </div>
          {conversations.length === 0 ? (
            <p className="px-2 py-2 text-xs text-[#8c8c8c]">Chưa có lịch sử truy vấn.</p>
          ) : (
            conversations.map((c) => {
              const active = c.conversation_id === activeConvId;
              return (
                <div
                  key={c.conversation_id}
                  onClick={() => selectConversation(c.conversation_id)}
                  className={`group flex items-center justify-between gap-2 px-2.5 py-2 rounded cursor-pointer text-xs transition-colors ${
                    active
                      ? "bg-[#e6f0ff] text-[#1d4ed8] font-medium"
                      : "text-[#434343] hover:bg-[#f0f0f0]"
                  }`}
                >
                  <div className="flex items-center gap-2 min-w-0">
                    <MessageSquare className="w-3.5 h-3.5 shrink-0 opacity-70" />
                    <span className="truncate">{c.title || "Cuộc trò chuyện"}</span>
                  </div>
                  <button
                    type="button"
                    onClick={(e) => handleDeleteConv(e, c.conversation_id)}
                    title="Xóa cuộc trò chuyện"
                    className="opacity-0 group-hover:opacity-100 p-0.5 rounded hover:bg-red-100 hover:text-red-700 transition-opacity"
                  >
                    <Trash2 className="w-3.5 h-3.5" />
                  </button>
                </div>
              );
            })
          )}
        </div>

        {/* Bottom Schema Summary */}
        <div className="p-3 border-t border-[#e5e7eb] bg-white/70">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wider text-[#8c8c8c] mb-1.5">
            <Table2 className="w-3.5 h-3.5" />
            <span>Dữ liệu khả dụng ({wsStatus?.tables.length || 0} bảng)</span>
          </div>
          <div className="space-y-1 max-h-28 overflow-y-auto">
            {(wsStatus?.tables || []).map((t) => (
              <div key={t.table_name} className="flex items-center justify-between text-xs text-[#595959]">
                <span className="font-mono truncate">{t.table_name}</span>
                <span className="text-[11px] text-[#8c8c8c] tabular-nums">{t.row_count.toLocaleString("vi-VN")}</span>
              </div>
            ))}
          </div>
        </div>
      </aside>

      {/* Main Centered 780px Thread Workspace */}
      <main className="flex-1 flex flex-col min-w-0 bg-white">
        <div className="flex-1 overflow-y-auto px-6 py-6">
          <div className="max-w-[780px] mx-auto space-y-5">
            {items.length === 0 ? (
              <div className="pt-12 pb-6 space-y-6">
                <div>
                  <h1 className="text-xl font-semibold text-[#262626]">Hỏi đáp dữ liệu</h1>
                  <p className="text-sm text-[#65676c] mt-1">
                    {hasTables
                      ? "Đặt câu hỏi bằng tiếng Việt trên các bảng dữ liệu đã được cấp quyền trong workspace."
                      : "Workspace chưa có dữ liệu. Chuyển sang tab Dữ liệu & Kết nối để tải file hoặc nối Google Sheets / KiotViet."}
                  </p>
                </div>

                {hasTables && (
                  <div className="grid sm:grid-cols-2 gap-2.5">
                    {[
                      "Tổng doanh thu tháng 1 và tháng 2/2026 theo từng chi nhánh",
                      "So sánh doanh thu tháng 2/2026 với tháng 1/2026, sản phẩm nào giảm mạnh nhất?",
                      "Mặt hàng nào bán chạy nhất theo số lượng trong tháng 2/2026?",
                      "Tổng giá vốn và biên lợi nhuận gộp theo từng sản phẩm",
                    ].map((prompt) => (
                      <button
                        key={prompt}
                        type="button"
                        onClick={() => submitQuestion(prompt)}
                        className="text-left p-3.5 rounded-lg border border-[#e5e7eb] hover:border-[#1d4ed8] hover:bg-[#eff6ff]/30 text-xs text-[#434343] leading-relaxed transition-colors"
                      >
                        {prompt}
                      </button>
                    ))}
                  </div>
                )}
              </div>
            ) : (
              items.map((it) => (
                <AnswerCard
                  key={it.id}
                  question={it.question}
                  response={it.response}
                  steps={it.steps}
                  loading={it.loading}
                  principal={principal}
                  onClarify={handleClarify}
                  onFeedback={handleFeedback}
                />
              ))
            )}
            <div ref={scrollEndRef} />
          </div>
        </div>

        {/* Sticky Bottom Composer */}
        <div className="border-t border-[#e5e7eb] bg-[#fafafa] px-6 py-3.5">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              submitQuestion();
            }}
            className="max-w-[780px] mx-auto flex flex-col gap-2"
          >
            <div className="flex items-center gap-2 bg-white border border-[#d9d9d9] focus-within:border-[#1d4ed8] rounded-lg px-3 py-2 shadow-2xs">
              <input
                type="text"
                value={question}
                onChange={(e) => setQuestion(e.target.value)}
                disabled={busy || !hasTables}
                placeholder={
                  hasTables
                    ? "Nhập câu hỏi phân tích (vd: doanh thu tháng này theo chi nhánh)..."
                    : "Cần nạp dữ liệu trước khi đặt câu hỏi"
                }
                className="flex-1 text-sm text-[#262626] placeholder:text-[#8c8c8c] focus:outline-none disabled:bg-transparent"
              />
              <button
                type="submit"
                disabled={busy || !question.trim() || !hasTables}
                className="px-3 py-1.5 rounded bg-[#262626] hover:bg-[#434343] text-white text-xs font-medium flex items-center gap-1.5 disabled:opacity-40 transition-colors"
              >
                <Send className="w-3.5 h-3.5" />
                <span>Gửi</span>
              </button>
            </div>
            <div className="flex items-center justify-between text-[11px] text-[#8c8c8c]">
              <div className="flex items-center gap-1.5">
                <Calendar className="w-3.5 h-3.5" />
                <span>Ngày mốc (as_of):</span>
                <input
                  type="date"
                  value={asOfDate}
                  onChange={(e) => setAsOfDate(e.target.value)}
                  className="bg-transparent border border-[#d9d9d9] rounded px-1.5 py-0.5 text-[#434343] font-mono text-[11px]"
                />
              </div>
              <span>Mọi phép tính chạy trực tiếp trên DuckDB đọc-duy-nhất theo quyền của bạn.</span>
            </div>
          </form>
        </div>
      </main>
    </div>
  );
};
