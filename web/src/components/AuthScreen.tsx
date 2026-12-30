import React, { useState } from "react";
import { Database, Lock, Mail, Store, User } from "lucide-react";
import { api, setStoredToken } from "../api/client";
import type { DemoPreset, Principal, UserRecord } from "../types/api";

interface AuthScreenProps {
  presets: DemoPreset[];
  onAuthenticated: (payload: {
    token: string;
    user: UserRecord | null;
    workspaceId: string;
    principal: Principal;
  }) => void;
}

export const AuthScreen: React.FC<AuthScreenProps> = ({ presets, onAuthenticated }) => {
  const [mode, setMode] = useState<"login" | "register">("login");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [displayName, setDisplayName] = useState("");
  const [workspaceName, setWorkspaceName] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setLoading(true);
    try {
      if (mode === "login") {
        const res = await api.login({ email, password });
        setStoredToken(res.access_token);
        onAuthenticated({
          token: res.access_token,
          user: res.user,
          workspaceId: res.workspace_id,
          principal: res.principal,
        });
      } else {
        const res = await api.register({
          email,
          password,
          display_name: displayName,
          workspace_name: workspaceName || undefined,
        });
        setStoredToken(res.access_token);
        onAuthenticated({
          token: res.access_token,
          user: res.user,
          workspaceId: res.workspace.workspace_id,
          principal: res.principal,
        });
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Đăng nhập thất bại");
    } finally {
      setLoading(false);
    }
  };

  const handlePresetLogin = async (preset: DemoPreset) => {
    setError(null);
    setLoading(true);
    try {
      if (preset.email && preset.password) {
        const res = await api.login({
          email: preset.email,
          password: preset.password,
          workspace_id: preset.workspace_id,
        });
        setStoredToken(res.access_token);
        onAuthenticated({
          token: res.access_token,
          user: res.user,
          workspaceId: res.workspace_id,
          principal: res.principal,
        });
      } else if (preset.token) {
        setStoredToken(preset.token);
        const me = await api.me();
        onAuthenticated({
          token: preset.token,
          user: me.user,
          workspaceId: me.workspace_id,
          principal: me.principal,
        });
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Không thể đăng nhập tài khoản mẫu");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="min-h-screen bg-[#fafafa] flex flex-col justify-center py-12 px-4 sm:px-6">
      <div className="sm:mx-auto sm:w-full sm:max-w-md">
        <div className="flex items-center justify-center gap-2.5 mb-6">
          <div className="w-8 h-8 rounded bg-[#262626] text-white flex items-center justify-center">
            <Database className="w-4 h-4" />
          </div>
          <span className="text-lg font-semibold tracking-tight text-[#262626]">DataMate</span>
        </div>

        <div className="bg-white border border-[#e5e7eb] rounded-lg shadow-sm p-7">
          <div className="flex border-b border-[#f0f0f0] mb-6 -mx-7 px-7">
            <button
              type="button"
              onClick={() => {
                setMode("login");
                setError(null);
              }}
              className={`pb-3 mr-6 text-sm font-medium border-b-2 transition-colors ${
                mode === "login"
                  ? "border-[#1d4ed8] text-[#262626]"
                  : "border-transparent text-[#8c8c8c] hover:text-[#434343]"
              }`}
            >
              Đăng nhập
            </button>
            <button
              type="button"
              onClick={() => {
                setMode("register");
                setError(null);
              }}
              className={`pb-3 text-sm font-medium border-b-2 transition-colors ${
                mode === "register"
                  ? "border-[#1d4ed8] text-[#262626]"
                  : "border-transparent text-[#8c8c8c] hover:text-[#434343]"
              }`}
            >
              Tạo workspace mới
            </button>
          </div>

          <form onSubmit={handleSubmit} className="space-y-4">
            {mode === "register" && (
              <>
                <div>
                  <label className="block text-xs font-medium text-[#434343] mb-1">Họ tên</label>
                  <div className="relative">
                    <User className="w-4 h-4 text-[#8c8c8c] absolute left-3 top-2.5" />
                    <input
                      type="text"
                      required
                      value={displayName}
                      onChange={(e) => setDisplayName(e.target.value)}
                      placeholder="Nguyễn Văn A"
                      className="w-full pl-9 pr-3 py-2 text-sm border border-[#d9d9d9] rounded focus:outline-none focus:border-[#1d4ed8]"
                    />
                  </div>
                </div>
                <div>
                  <label className="block text-xs font-medium text-[#434343] mb-1">Tên cửa hàng / Doanh nghiệp</label>
                  <div className="relative">
                    <Store className="w-4 h-4 text-[#8c8c8c] absolute left-3 top-2.5" />
                    <input
                      type="text"
                      value={workspaceName}
                      onChange={(e) => setWorkspaceName(e.target.value)}
                      placeholder="Chuỗi Cà Phê Phố"
                      className="w-full pl-9 pr-3 py-2 text-sm border border-[#d9d9d9] rounded focus:outline-none focus:border-[#1d4ed8]"
                    />
                  </div>
                </div>
              </>
            )}

            <div>
              <label className="block text-xs font-medium text-[#434343] mb-1">Email</label>
              <div className="relative">
                <Mail className="w-4 h-4 text-[#8c8c8c] absolute left-3 top-2.5" />
                <input
                  type="email"
                  required
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  placeholder="ten@cuahang.vn"
                  className="w-full pl-9 pr-3 py-2 text-sm border border-[#d9d9d9] rounded focus:outline-none focus:border-[#1d4ed8]"
                />
              </div>
            </div>

            <div>
              <label className="block text-xs font-medium text-[#434343] mb-1">Mật khẩu</label>
              <div className="relative">
                <Lock className="w-4 h-4 text-[#8c8c8c] absolute left-3 top-2.5" />
                <input
                  type="password"
                  required
                  minLength={6}
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  placeholder="••••••••"
                  className="w-full pl-9 pr-3 py-2 text-sm border border-[#d9d9d9] rounded focus:outline-none focus:border-[#1d4ed8]"
                />
              </div>
            </div>

            {error && (
              <div className="text-xs text-red-700 bg-red-50 border border-red-200 rounded px-3 py-2">{error}</div>
            )}

            <button
              type="submit"
              disabled={loading}
              className="w-full py-2 px-4 rounded bg-[#262626] hover:bg-[#434343] text-white text-sm font-medium transition-colors disabled:opacity-50"
            >
              {loading ? "Đang xử lý..." : mode === "login" ? "Đăng nhập" : "Đăng ký & Khởi tạo Workspace"}
            </button>
          </form>

          {presets.length > 0 && (
            <div className="mt-6 pt-5 border-t border-[#f0f0f0]">
              <p className="text-xs font-medium text-[#8c8c8c] mb-2.5">Đăng nhập nhanh môi trường Demo</p>
              <div className="space-y-2">
                {presets.map((p) => (
                  <button
                    key={p.label}
                    type="button"
                    disabled={loading}
                    onClick={() => handlePresetLogin(p)}
                    className="w-full text-left px-3 py-2 rounded border border-[#e5e7eb] hover:border-[#1d4ed8] hover:bg-[#eff6ff]/40 transition-colors flex items-center justify-between text-xs"
                  >
                    <span className="font-medium text-[#262626]">{p.label}</span>
                    <span className="text-[#8c8c8c] font-mono">{p.email || p.workspace_id}</span>
                  </button>
                ))}
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
};
