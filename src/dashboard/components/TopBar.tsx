interface TopBarProps {
  runtimeLabel: string;
  statusDot: "ok" | "warn" | "err" | "accent" | "";
  statusText: string;
  theme: "dark" | "light";
  showSignOut: boolean;
  onRefresh: () => void;
  onToggleTheme: () => void;
  onSignOut: () => void;
}

export function TopBar({
  runtimeLabel,
  statusDot,
  statusText,
  theme,
  showSignOut,
  onRefresh,
  onToggleTheme,
  onSignOut,
}: TopBarProps) {
  return (
    <header className="topbar">
      <div className="topbar-inner">
        <div className="topbar-left">
          <div className="brand-emblem" aria-hidden="true">
            <svg width="20" height="20" viewBox="0 0 20 20" fill="none">
              <path d="M11.5 2L4 11H10L8.5 18L16 9H10L11.5 2Z" fill="currentColor" />
            </svg>
          </div>
          <div className="brand-title">
            <span>electric-ts</span>
            <span className="brand-pill">STATUS</span>
          </div>
          <div className="nav-meta">{runtimeLabel}</div>
        </div>
        <div className="topbar-right">
          <div className="nav-status">
            <span className={`sq-dot${statusDot ? ` ${statusDot}` : ""}`} />
            <span>{statusText}</span>
          </div>
          <button type="button" className="nav-btn" onClick={onRefresh}>
            REFRESH
          </button>
          <button type="button" className="nav-btn" onClick={onToggleTheme}>
            {theme === "dark" ? "LIGHT" : "DARK"}
          </button>
          {showSignOut && (
            <button type="button" className="nav-btn primary" onClick={onSignOut}>
              SIGN OUT
            </button>
          )}
        </div>
      </div>
    </header>
  );
}
