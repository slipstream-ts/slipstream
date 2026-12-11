import { useCallback, useEffect, useRef, useState } from "react";
import { AuthGate } from "./components/AuthGate.tsx";
import { ReplicationSection } from "./components/ReplicationSection.tsx";
import { ShapesTable } from "./components/ShapesTable.tsx";
import { StorageSection } from "./components/StorageSection.tsx";
import { TelemetrySection } from "./components/TelemetrySection.tsx";
import { TopBar } from "./components/TopBar.tsx";
import type { DashboardStats, PostgresHealth } from "./types.ts";

const SECRET_KEY = "electric_ts_dashboard_secret";
const THEME_KEY = "electric_ts_dashboard_theme";

function getApiBase(): string {
  return `${window.location.pathname.replace(/\/+$/, "")}/api`;
}

function consumeInitialSecret(): string {
  const qs = new URLSearchParams(window.location.search);
  if (qs.has("secret")) {
    const s = qs.get("secret") || "";
    if (s) sessionStorage.setItem(SECRET_KEY, s);
    qs.delete("secret");
    const clean =
      window.location.pathname +
      (qs.toString() ? `?${qs.toString()}` : "") +
      window.location.hash;
    window.history.replaceState(null, "", clean);
    return s;
  }
  return sessionStorage.getItem(SECRET_KEY) || "";
}

function getInitialTheme(): "dark" | "light" {
  try {
    return localStorage.getItem(THEME_KEY) === "light" ? "light" : "dark";
  } catch {
    return "dark";
  }
}

export function App() {
  const [secret, setSecret] = useState<string>(() => consumeInitialSecret());
  const secretRef = useRef(secret);
  secretRef.current = secret;

  const [theme, setTheme] = useState<"dark" | "light">(() => getInitialTheme());
  const [locked, setLocked] = useState<boolean>(false);
  const [authError, setAuthError] = useState<string>("");
  const [offline, setOffline] = useState<boolean>(false);
  const [stats, setStats] = useState<DashboardStats | null>(null);
  const [pg, setPg] = useState<PostgresHealth | null>(null);
  const [banner, setBanner] = useState<{ msg: string; kind: "ok" | "err" } | null>(null);

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch {
      // ignore storage failures
    }
  }, [theme]);

  const apiFetch = useCallback(async (path: string, init?: RequestInit): Promise<Response | null> => {
    const headers = new Headers(init?.headers);
    const currentSecret = secretRef.current;
    if (currentSecret) headers.set("Authorization", `Bearer ${currentSecret}`);
    const res = await fetch(`${getApiBase()}${path}`, { ...init, headers });
    if (res.status === 401) {
      sessionStorage.removeItem(SECRET_KEY);
      setLocked(true);
      setAuthError(currentSecret ? "Invalid secret. Please try again." : "");
      return null;
    }
    return res;
  }, []);

  const fetchStats = useCallback(async (): Promise<boolean> => {
    try {
      const res = await apiFetch("/stats");
      if (!res) return false;
      if (!res.ok) {
        setBanner({ msg: `Failed to load stats (HTTP ${res.status})`, kind: "err" });
        return false;
      }
      const data = (await res.json()) as DashboardStats;
      setStats(data);
      setLocked(false);
      setOffline(false);
      return true;
    } catch {
      setOffline(true);
      return false;
    }
  }, [apiFetch]);

  const fetchPg = useCallback(
    async (force = false): Promise<void> => {
      try {
        const res = await apiFetch(`/postgres${force ? "?refresh=1" : ""}`);
        if (!res || !res.ok) return;
        setPg((await res.json()) as PostgresHealth);
      } catch {
        // ignore transient errors
      }
    },
    [apiFetch]
  );

  // Initial load + polling while unlocked
  useEffect(() => {
    let active = true;
    let statsTimer: number | undefined;
    let pgTimer: number | undefined;

    (async () => {
      const ok = await fetchStats();
      if (!active || !ok) return;
      void fetchPg(false);
      statsTimer = window.setInterval(() => void fetchStats(), 2000);
      pgTimer = window.setInterval(() => void fetchPg(false), 10000);
    })();

    return () => {
      active = false;
      if (statsTimer !== undefined) window.clearInterval(statsTimer);
      if (pgTimer !== undefined) window.clearInterval(pgTimer);
    };
  }, [fetchStats, fetchPg, locked]);

  const handleUnlock = async (candidate: string) => {
    secretRef.current = candidate;
    setSecret(candidate);
    sessionStorage.setItem(SECRET_KEY, candidate);
    setAuthError("");
    const ok = await fetchStats();
    if (ok) {
      void fetchPg(false);
    }
  };

  const handleSignOut = () => {
    secretRef.current = "";
    setSecret("");
    sessionStorage.removeItem(SECRET_KEY);
    setStats(null);
    setPg(null);
    setAuthError("");
    setLocked(true);
  };

  const handleCompact = async (handle: string) => {
    const res = await apiFetch(`/shapes/${encodeURIComponent(handle)}/compact`, {
      method: "POST",
    });
    if (!res) return;
    const body = (await res.json().catch(() => ({}))) as {
      error?: string;
      removedEntries?: number;
      remainingEntries?: number;
    };
    if (res.ok) {
      setBanner({
        msg: `Compacted ${handle}: removed ${body.removedEntries ?? 0} entries (${body.remainingEntries ?? 0} remaining).`,
        kind: "ok",
      });
      void fetchStats();
    } else {
      setBanner({ msg: `Compact failed: ${body.error ?? res.status}`, kind: "err" });
    }
  };

  const handleDelete = async (handle: string) => {
    const res = await apiFetch(`/shapes/${encodeURIComponent(handle)}`, {
      method: "DELETE",
    });
    if (!res) return;
    if (res.ok) {
      setBanner({
        msg: `Deleted handle ${handle} (clients notified with 409 must-refetch).`,
        kind: "ok",
      });
      void fetchStats();
    } else {
      const body = (await res.json().catch(() => ({}))) as { error?: string };
      setBanner({ msg: `Delete failed: ${body.error ?? res.status}`, kind: "err" });
    }
  };

  let statusDot: "ok" | "warn" | "err" | "accent" | "" = "";
  let statusText = "CONNECTING";
  if (locked) {
    statusDot = "warn";
    statusText = "LOCKED";
  } else if (offline) {
    statusDot = "err";
    statusText = "OFFLINE";
  } else if (stats) {
    if (!stats.replication.enabled) {
      statusDot = "accent";
      statusText = "LOCAL MODE";
    } else if (stats.replication.connected) {
      statusDot = "ok";
      statusText = "LIVE · CONNECTED";
    } else {
      statusDot = "err";
      statusText = "DISCONNECTED";
    }
  }

  const runtimeLabel = stats
    ? `${stats.runtime.runtime.toUpperCase()} · PID ${stats.runtime.pid}`
    : "NODE · PID —";

  return (
    <>
      <TopBar
        runtimeLabel={runtimeLabel}
        statusDot={statusDot}
        statusText={statusText}
        theme={theme}
        showSignOut={!locked && Boolean(secret)}
        onRefresh={() => {
          void fetchStats();
          void fetchPg(true);
        }}
        onToggleTheme={() => setTheme((t) => (t === "dark" ? "light" : "dark"))}
        onSignOut={handleSignOut}
      />

      {locked ? (
        <AuthGate error={authError} onSubmit={handleUnlock} />
      ) : stats ? (
        <main className="frame">
          {banner && (
            <div className={`banner ${banner.kind}`}>
              <span>{banner.msg}</span>
              <button type="button" className="btn" onClick={() => setBanner(null)}>
                DISMISS
              </button>
            </div>
          )}

          <ReplicationSection replication={stats.replication} pg={pg} />
          <TelemetrySection stats={stats} />
          <StorageSection stats={stats} />
          <ShapesTable stats={stats} onCompact={handleCompact} onDelete={handleDelete} />

          <div className="footer-bar">
            <span>electric-ts · Built-in Status Console</span>
            <span>
              Last updated: {new Date(stats.now).toLocaleTimeString([], { hour12: false })}
            </span>
          </div>
        </main>
      ) : (
        <main className="frame">
          <div className="empty-state">Connecting to electric-ts status API…</div>
        </main>
      )}
    </>
  );
}
