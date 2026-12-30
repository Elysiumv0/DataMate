import React, { useEffect, useState } from "react";
import { Activity, Cpu, Database, ExternalLink, Server } from "lucide-react";
import { api } from "../api/client";
import type { Principal, SystemStatus, WorkspaceStatus } from "../types/api";

interface SettingsPageProps {
  principal: Principal;
  wsStatus: WorkspaceStatus | null;
}

export const SettingsPage: React.FC<SettingsPageProps> = ({ principal, wsStatus }) => {
  const [sys, setSys] = useState<SystemStatus | null>(null);

  useEffect(() => {
    api.systemStatus().then(setSys).catch(() => {});
  }, []);

  return (
    <main className="flex-1 overflow-y-auto bg-white p-6">
      <div className="max-w-3xl mx-auto space-y-6">
        <div>
          <h2 className="text-base font-semibold text-[#262626]">Cài đặt & Hạ tầng vận hành</h2>
          <p className="text-xs text-[#65676c] mt-0.5">
            Thông số kết nối mô hình LLM, kho lưu trữ Medallion và trạng thái snapshot của workspace hiện tại.
          </p>
        </div>

        <div className="border border-[#e5e7eb] rounded-lg divide-y divide-[#f0f0f0]">
          <div className="p-4 flex items-center justify-between text-xs">
            <div className="flex items-center gap-2 text-[#434343] font-medium">
              <Database className="w-4 h-4 text-[#8c8c8c]" />
              <span>Workspace & Active Snapshot</span>
            </div>
            <div className="font-mono text-[#262626]">
              {principal.workspace_id} · {wsStatus?.active_snapshot_id || "chưa có dữ liệu"}
            </div>
          </div>

          <div className="p-4 flex items-center justify-between text-xs">
            <div className="flex items-center gap-2 text-[#434343] font-medium">
              <Cpu className="w-4 h-4 text-[#8c8c8c]" />
              <span>Mô hình LLM & Endpoint</span>
            </div>
            <div className="text-right">
              <div className="font-mono text-[#262626]">{sys?.llm_model || "—"}</div>
              <div className="text-[11px] font-mono text-[#8c8c8c]">{sys?.llm_endpoint || "—"}</div>
            </div>
          </div>

          <div className="p-4 flex items-center justify-between text-xs">
            <div className="flex items-center gap-2 text-[#434343] font-medium">
              <Server className="w-4 h-4 text-[#8c8c8c]" />
              <span>Storage & Catalog Backend</span>
            </div>
            <div className="font-mono text-[#262626]">
              {sys ? `${sys.storage_backend} / ${sys.catalog_backend}` : "—"}
            </div>
          </div>

          <div className="p-4 flex items-center justify-between text-xs">
            <div className="flex items-center gap-2 text-[#434343] font-medium">
              <Activity className="w-4 h-4 text-[#8c8c8c]" />
              <span>Observability & API Specs</span>
            </div>
            <div className="flex items-center gap-3">
              <a
                href="/metrics"
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1 text-[#1d4ed8] hover:underline"
              >
                <span>Prometheus /metrics</span>
                <ExternalLink className="w-3 h-3" />
              </a>
              <a
                href="/docs"
                target="_blank"
                rel="noreferrer"
                className="inline-flex items-center gap-1 text-[#1d4ed8] hover:underline"
              >
                <span>OpenAPI /docs</span>
                <ExternalLink className="w-3 h-3" />
              </a>
            </div>
          </div>
        </div>
      </div>
    </main>
  );
};
