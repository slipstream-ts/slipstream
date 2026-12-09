"use client";

import { useState } from "react";

const NAV_ITEMS = [
  { label: "HOW IT WORKS", href: "#sync-flow" },
  { label: "1-2-3 SETUP", href: "#setup" },
  { label: "CAPABILITIES", href: "#capabilities" },
];

export function TopNav() {
  const [copied, setCopied] = useState(false);

  const copyInstall = () => {
    navigator.clipboard?.writeText(
      'DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" npx electric-ts'
    );
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <header className="sticky top-0 z-50 w-full border-b border-white/15 bg-[#040507]/95 text-white backdrop-blur-md">
      <div className="mx-auto flex h-14 max-w-[1440px] items-stretch justify-between">
        <div className="flex items-stretch">
          <a
            href="#sync-flow"
            className="flex w-14 shrink-0 items-center justify-center bg-[#1f69eb] text-white transition-colors hover:bg-[#1554c7]"
            aria-label="electric-ts home"
          >
            <svg
              width="20"
              height="20"
              viewBox="0 0 20 20"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M11.5 2L4 11H10L8.5 18L16 9H10L11.5 2Z"
                fill="currentColor"
              />
            </svg>
          </a>

          <a
            href="#sync-flow"
            className="flex items-center gap-2.5 border-r border-white/15 px-4 text-sm font-semibold tracking-[-0.02em] text-white hover:bg-white/[0.04]"
          >
            <span>electric-ts</span>
            <span className="border border-white/20 bg-white/[0.06] px-1.5 py-0.5 font-mono text-[10px] font-normal tracking-wider text-zinc-300">
              v0.1.0
            </span>
          </a>

          <nav className="hidden items-stretch md:flex" aria-label="Primary">
            {NAV_ITEMS.map((item) => (
              <a
                key={item.href}
                href={item.href}
                className="flex items-center border-r border-white/15 px-4 font-mono text-[11px] tracking-[0.1em] text-zinc-300 transition-colors hover:bg-white/[0.06] hover:text-white"
              >
                {item.label}
              </a>
            ))}
          </nav>
        </div>

        <div className="flex items-stretch">
          <button
            type="button"
            onClick={copyInstall}
            className="hidden items-center gap-2 border-l border-white/15 px-4 font-mono text-[11px] tracking-[0.08em] text-zinc-300 transition-colors hover:bg-white/[0.06] hover:text-white lg:flex cursor-pointer"
          >
            <span className="inline-block h-1.5 w-1.5 bg-[#c4f86b]" />
            <span>{copied ? "COPIED CLI CMD" : "$ NPX ELECTRIC-TS"}</span>
          </button>

          <a
            href="https://electric-ts-demo.vercel.app"
            target="_blank"
            rel="noreferrer"
            className="flex items-center gap-1.5 border-l border-white/15 px-4 font-mono text-[11px] tracking-[0.1em] text-[#c4f86b] transition-colors hover:bg-white/[0.08]"
          >
            <span>LIVE DEMO</span>
            <span aria-hidden="true">↗</span>
          </a>

          <a
            href="https://github.com/WattsBros/electric-ts"
            target="_blank"
            rel="noreferrer"
            className="flex items-center gap-1.5 border-l border-white/15 px-4 font-mono text-[11px] tracking-[0.1em] text-zinc-200 transition-colors hover:bg-white/[0.08]"
          >
            <span>GITHUB</span>
            <span aria-hidden="true">↗</span>
          </a>

          <a
            href="#setup"
            className="flex items-center gap-2 border-l border-white bg-white px-5 font-mono text-[11px] font-semibold tracking-[0.1em] text-[#040507] transition-colors hover:border-[#1f69eb] hover:bg-[#1f69eb] hover:text-white"
          >
            <span>GET STARTED</span>
            <span aria-hidden="true">&gt;</span>
          </a>
        </div>
      </div>
    </header>
  );
}
