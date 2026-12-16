"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useState } from "react";

const NAV_ITEMS = [
  { label: "HOW IT WORKS", href: "/#sync-flow" },
  { label: "1-2-3 SETUP", href: "/#setup" },
  { label: "CAPABILITIES", href: "/#capabilities" },
  { label: "DOCS", href: "/docs" },
];

export function TopNav() {
  const pathname = usePathname();
  const isDocs = pathname.startsWith("/docs");
  const [copied, setCopied] = useState(false);

  const copyInstall = () => {
    navigator.clipboard?.writeText(
      'DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" HOST=127.0.0.1 ELECTRIC_INSECURE=true npx slipstream-ts@alpha'
    );
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <header className="sticky top-0 z-50 w-full border-b border-white/15 bg-[#040507]/95 text-white backdrop-blur-md">
      <div className="mx-auto flex h-14 max-w-[1440px] items-stretch justify-between">
        <div className="flex min-w-0 items-stretch">
          <Link
            href="/"
            className="flex w-11 shrink-0 items-center justify-center bg-[#1f69eb] text-white transition-colors hover:bg-[#1554c7] sm:w-14"
            aria-label="Slipstream home"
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
          </Link>

          <Link
            href="/"
            className="flex shrink-0 items-center gap-2.5 px-2.5 text-[13px] font-semibold whitespace-nowrap tracking-[-0.02em] text-white hover:bg-white/[0.04] sm:px-4 sm:text-sm md:border-r md:border-white/15"
          >
            <span>Slipstream</span>
            <span className="hidden border border-white/20 bg-white/[0.06] px-1.5 py-0.5 font-mono text-[10px] font-normal tracking-wider text-zinc-300 sm:inline-block">
              v0.1.0
            </span>
          </Link>

          <nav className="hidden items-stretch md:flex" aria-label="Primary">
            {NAV_ITEMS.map((item) => {
              const active = item.href === "/docs" && isDocs;
              return (
                <Link
                  key={item.href}
                  href={item.href}
                  className={`flex items-center border-r border-white/15 bg-clip-padding px-4 font-mono text-[11px] whitespace-nowrap tracking-[0.1em] transition-colors ${
                    active
                      ? "bg-white/[0.08] text-white"
                      : "text-zinc-300 hover:bg-white/[0.06] hover:text-white"
                  }`}
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>
        </div>

        <div className="flex shrink-0 items-stretch">
          <Link
            href="/docs"
            className={`flex items-center border-l border-white/15 bg-clip-padding px-2.5 font-mono text-[10px] whitespace-nowrap tracking-[0.08em] transition-colors sm:px-3 sm:text-[11px] sm:tracking-[0.1em] md:hidden ${
              isDocs
                ? "bg-white/[0.08] text-white"
                : "text-zinc-300 hover:bg-white/[0.06] hover:text-white"
            }`}
          >
            DOCS
          </Link>

          <button
            type="button"
            onClick={copyInstall}
            className="hidden items-center gap-2 border-l border-white/15 px-4 font-mono text-[11px] whitespace-nowrap tracking-[0.08em] text-zinc-300 transition-colors hover:bg-white/[0.06] hover:text-white lg:flex cursor-pointer"
          >
            <span className="inline-block h-1.5 w-1.5 bg-[#c4f86b]" />
            <span>{copied ? "COPIED CLI CMD" : "$ NPX SLIPSTREAM-TS@ALPHA"}</span>
          </button>

          <a
            href="https://electric-ts-demo.vercel.app"
            target="_blank"
            rel="noreferrer"
            className="flex items-center gap-1 border-l border-white/15 px-2.5 font-mono text-[10px] whitespace-nowrap tracking-[0.08em] text-[#c4f86b] transition-colors hover:bg-white/[0.08] sm:gap-1.5 sm:px-4 sm:text-[11px] sm:tracking-[0.1em]"
          >
            <span className="sm:hidden">DEMO</span>
            <span className="hidden sm:inline">LIVE DEMO</span>
            <span aria-hidden="true">↗</span>
          </a>

          <a
            href="https://github.com/WattsBros/slipstream-ts"
            target="_blank"
            rel="noreferrer"
            className="flex items-center gap-1 border-l border-white bg-white px-2.5 font-mono text-[10px] font-semibold whitespace-nowrap tracking-[0.08em] text-[#040507] transition-colors hover:border-[#1f69eb] hover:bg-[#1f69eb] hover:text-white sm:gap-1.5 sm:px-5 sm:text-[11px] sm:tracking-[0.1em]"
          >
            <span>GITHUB</span>
            <span aria-hidden="true">↗</span>
          </a>
        </div>
      </div>
    </header>
  );
}
