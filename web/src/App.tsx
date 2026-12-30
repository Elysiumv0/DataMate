import React, { useCallback, useEffect, useState } from "react";
import { api, getStoredToken, setStoredToken } from "./api/client";
import { AuthScreen } from "./components/AuthScreen";
import { type AppTab, HeaderBar } from "./components/HeaderBar";
import { DashboardPage } from "./pages/DashboardPage";
import { DataSourcesPage } from "./pages/DataSourcesPage";
import { InsightsPage } from "./pages/InsightsPage";
import { KnowledgePage } from "./pages/KnowledgePage";
import { SettingsPage } from "./pages/SettingsPage";
import { TeamRbacPage } from "./pages/TeamRbacPage";
import { ThreadsPage } from "./pages/ThreadsPage";
import type { DemoPreset, Principal, UserRecord, WorkspaceStatus } from "./types/api";

export const App: React.FC = () => {
  const [initializing, setInitializing] = useState(true);
  const [presets, setPresets] = useState<DemoPreset[]>([]);
  const [defaultAsOfDate, setDefaultAsOfDate] = useState(new Date().toISOString().slice(0, 10));

  const [principal, setPrincipal] = useState<Principal | null>(null);
  const [user, setUser] = useState<UserRecord | null>(null);
  const [workspaceId, setWorkspaceId] = useState<string | null>(null);
  const [wsStatus, setWsStatus] = useState<WorkspaceStatus | null>(null);
  const [activeTab, setActiveTab] = useState<AppTab>("threads");

  const refreshWorkspaceStatus = useCallback(async (wsId: string) => {
    try {
      const st = await api.workspaceStatus(wsId);
      setWsStatus(st);
      setPrincipal(st.principal);
    } catch {
      setWsStatus(null);
    }
  }, []);

  useEffect(() => {
    const bootstrap = async () => {
      try {
        const p = await api.getPresets();
        setPresets(p.presets || []);
        if (p.default_as_of_date) setDefaultAsOfDate(p.default_as_of_date);
      } catch {
        // ignore
      }
      const tok = getStoredToken();
      if (tok) {
        try {
          const me = await api.me();
          setUser(me.user);
          setPrincipal(me.principal);
          setWorkspaceId(me.workspace_id);
          await refreshWorkspaceStatus(me.workspace_id);
        } catch {
          setStoredToken(null);
        }
      }
      setInitializing(false);
    };
    bootstrap();
  }, [refreshWorkspaceStatus]);

  const handleAuthenticated = async (payload: {
    token: string;
    user: UserRecord | null;
    workspaceId: string;
    principal: Principal;
  }) => {
    setUser(payload.user);
    setPrincipal(payload.principal);
    setWorkspaceId(payload.workspaceId);
    setActiveTab("threads");
    await refreshWorkspaceStatus(payload.workspaceId);
  };

  const handleLogout = async () => {
    try {
      await api.logout();
    } catch {
      // ignore
    }
    setStoredToken(null);
    setPrincipal(null);
    setUser(null);
    setWorkspaceId(null);
    setWsStatus(null);
  };

  if (initializing) {
    return (
      <div className="h-screen flex items-center justify-center bg-[#fafafa] text-xs text-[#8c8c8c]">
        Đang khởi tạo phiên làm việc...
      </div>
    );
  }

  if (!principal || !workspaceId) {
    return <AuthScreen presets={presets} onAuthenticated={handleAuthenticated} />;
  }

  return (
    <div className="h-screen flex flex-col overflow-hidden bg-white">
      <HeaderBar
        activeTab={activeTab}
        onSelectTab={setActiveTab}
        principal={principal}
        user={user}
        onLogout={handleLogout}
      />

      {activeTab === "threads" && (
        <ThreadsPage
          workspaceId={workspaceId}
          principal={principal}
          wsStatus={wsStatus}
          defaultAsOfDate={defaultAsOfDate}
        />
      )}

      {activeTab === "dashboard" && <DashboardPage workspaceId={workspaceId} principal={principal} />}

      {activeTab === "insights" && <InsightsPage workspaceId={workspaceId} principal={principal} />}

      {activeTab === "knowledge" && principal.is_owner && <KnowledgePage workspaceId={workspaceId} />}

      {activeTab === "sources" && (
        <DataSourcesPage
          workspaceId={workspaceId}
          principal={principal}
          wsStatus={wsStatus}
          onDataUpdated={() => refreshWorkspaceStatus(workspaceId)}
        />
      )}

      {activeTab === "team" && principal.is_owner && (
        <TeamRbacPage
          workspaceId={workspaceId}
          onPolicyApplied={() => refreshWorkspaceStatus(workspaceId)}
        />
      )}

      {activeTab === "settings" && <SettingsPage principal={principal} wsStatus={wsStatus} />}
    </div>
  );
};

export default App;
