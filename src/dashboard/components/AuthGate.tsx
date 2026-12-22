import { useState } from "react";

interface AuthGateProps {
  error: string;
  onSubmit: (secret: string) => Promise<void>;
}

export function AuthGate({ error, onSubmit }: AuthGateProps) {
  const [value, setValue] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = value.trim();
    if (!trimmed || submitting) return;
    setSubmitting(true);
    try {
      await onSubmit(trimmed);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="auth-stage">
      <div className="auth-card">
        <div className="auth-head">
          <div className="auth-icon" aria-hidden="true">
            <svg width="16" height="16" viewBox="0 0 20 20" fill="none">
              <path d="M11.5 2L4 11H10L8.5 18L16 9H10L11.5 2Z" fill="currentColor" />
            </svg>
          </div>
          <div>
            <div className="auth-title">Slipstream // Status Console</div>
            <div className="mono auth-subtitle">AUTHENTICATION REQUIRED</div>
          </div>
        </div>
        <form className="auth-body" onSubmit={handleSubmit}>
          <label className="auth-label" htmlFor="secret-input">
            Dashboard password
          </label>
          <input
            className="auth-input"
            id="secret-input"
            type="password"
            autoComplete="current-password"
            autoFocus
            placeholder="Enter dashboard password"
            value={value}
            onChange={(e) => setValue(e.target.value)}
            required
          />
          <button className="auth-submit" type="submit" disabled={submitting}>
            {submitting ? "VERIFYING…" : "UNLOCK STATUS CONSOLE"}
          </button>
          <div className="auth-err">{error}</div>
        </form>
      </div>
    </div>
  );
}
