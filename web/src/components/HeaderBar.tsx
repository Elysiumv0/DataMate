import React from "react";
import { Activity, BookOpen, Database, LayoutDashboard, LogOut, MessageSquare, Settings, Shield, Table2 } from "lucide-react";
import type { Principal, UserRecord } from "../types/api";

export type AppTab = "threads" | "dashboard" | "insights" | "knowledge" | "sources" | "team" | "settings";

interface HeaderBarProps {
  activeTab: AppTab;
  onSelectTab: (tab: AppTab) => void;
  principal: Principal;
  user: UserRecord | null;
  onLogout: () => void;
}

export const HeaderBar: React.FC<HeaderBarProps> = ({
  activeTab,
  onSelectTab,
  principal,
  user,
  onLogout,
}) => {
  const navItems: { id: AppTab; label: string; icon: React.ReactNode; ownerOnly?: boolean }[] = [
    { id: "threads", label: "Hỏi đáp", icon: <MessageSquare className="w-3.5 h-3.5" /> },
    { id: "dashboard", label: "Dashboard", icon: <LayoutDashboard className="w-3.5 h-3.5" /> },
    { id: "insights", label: "Cảnh báo & Điều tra", icon: <Activity className="w-3.5 h-3.5" /> },
    { id: "knowledge", label: "Từ điển & VQR", icon: <BookOpen className="w-3.5 h-3.5" />, ownerOnly: true },
    { id: "sources", label: "Dữ liệu & Kết nối", icon: <Table2 className="w-3.5 h-3.5" /> },
    { id: "team", label: "Thành viên & RBAC", icon: <Shield className="w-3.5 h-3.5" />, ownerOnly: true },
    { id: "settings", label: "Cài đặt", icon: <Settings className="w-3.5 h-3.5" /> },
  ];

  const rlsSummary = Object.entries(principal.row_filters || {})
    .map(([k, v]) => `${k}=${v.join(",")}`)
    .join(" · ");

  return (
    <header className="h-12 bg-[#262626] text-white border-b border-[#3a3a3a] px-4 flex items-center justify-between shrink-0 select-none overflow-x-auto">
      <div className="flex items-center gap-5 shrink-0">
        <div className="flex items-center gap-2">
          <div className="w-6 h-6 rounded bg-[#1d4ed8] flex items-center justify-center">
            <Database className="w-3.5 h-3.5 text-white" />
          </div>
          <span className="text-sm font-semibold tracking-tight">DataMate</span>
          <span className="hidden xl:inline text-[11px] font-mono text-neutral-400 bg-neutral-800 px-1.5 py-0.5 rounded">
            {principal.workspace_id}
          </span>
        </div>

        <nav className="flex items-center gap-1">
          {navItems
            .filter((item) => !item.ownerOnly || principal.is_owner)
            .map((item) => {
              const active = activeTab === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => onSelectTab(item.id)}
                  className={`flex items-center gap-1.5 px-2.5 py-1 rounded-full text-xs font-medium whitespace-nowrap transition-colors ${
                    active
                      ? "bg-white text-[#262626]"
                      : "text-neutral-300 hover:text-white hover:bg-neutral-700/70"
                  }`}
                >
                  {item.icon}
                  <span>{item.label}</span>
                </button>
              );
            })}
        </nav>
      </div>

      <div className="flex items-center gap-2.5 text-xs shrink-0 ml-3">
        <div className="hidden lg:flex items-center gap-2">
          <span className="px-2 py-0.5 rounded bg-neutral-800 border border-neutral-700 text-neutral-200 font-medium">
            {principal.is_owner ? "Owner" : principal.role_id}
          </span>
          {rlsSummary && (
            <span className="px-2 py-0.5 rounded bg-amber-900/60 border border-amber-700/70 text-amber-200 font-mono text-[11px]">
              RLS: {rlsSummary}
            </span>
          )}
          <span className="text-neutral-300 max-w-[140px] truncate">
            {user?.display_name || user?.email || principal.user_id}
          </span>
        </div>
        <button
          type="button"
          onClick={onLogout}
          title="Đăng xuất"
          className="p-1.5 rounded text-neutral-300 hover:text-white hover:bg-neutral-700 transition-colors"
        >
          <LogOut className="w-4 h-4" />
        </button>
      </div>
    </header>
  );
};
