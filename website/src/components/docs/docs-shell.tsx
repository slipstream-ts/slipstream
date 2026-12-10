"use client";

import Link from "next/link";
import { useEffect, useState } from "react";
import type { DocGroup, DocHeading, DocPage } from "@/lib/docs/types";

export function DocsShell({
  groups,
  currentPage,
  currentGroup,
  headings,
  prevPage,
  nextPage,
  children,
}: {
  groups: DocGroup[];
  currentPage: DocPage;
  currentGroup: DocGroup;
  headings: DocHeading[];
  prevPage: DocPage | null;
  nextPage: DocPage | null;
  children: React.ReactNode;
}) {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);

  useEffect(() => {
    if (!mobileMenuOpen) return;
    const prevOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") setMobileMenuOpen(false);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      document.body.style.overflow = prevOverflow;
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [mobileMenuOpen]);

  const sidebarContent = (
    <nav aria-label="Documentation" className="space-y-7">
      {groups.map((group) => (
        <div key={group.id}>
          <div className="mb-2.5 flex items-center gap-2 font-mono text-[10.5px] font-semibold tracking-[0.12em] text-[#4b616b] uppercase">
            <span className="text-[#1f69eb]">{group.code}</span>
            <span>{group.title}</span>
          </div>
          <ul className="space-y-0.5 border-l border-[#0b222c]/12">
            {group.pages.map((page) => {
              const active = page.slug === currentPage.slug;
              return (
                <li key={page.slug}>
                  <Link
                    href={`/docs/${page.slug}`}
                    onClick={() => setMobileMenuOpen(false)}
                    className={`-ml-px flex items-center justify-between gap-2 border-l-2 py-1.5 pl-3.5 pr-2 text-[13.5px] transition-colors ${
                      active
                        ? "border-[#1f69eb] bg-[#f3f7ff] font-medium text-[#1f69eb]"
                        : "border-transparent text-[#354b56] hover:border-[#0b222c]/35 hover:text-[#0b222c]"
                    }`}
                  >
                    <span className="truncate">
                      {page.shortTitle ?? page.title}
                    </span>
                    {page.badge && (
                      <span
                        className={`shrink-0 px-1.5 py-0.5 font-mono text-[9px] font-semibold tracking-[0.08em] uppercase ${
                          page.badge.variant === "recommended"
                            ? "bg-[#1f69eb]/12 text-[#1f69eb]"
                            : "bg-[#0b222c]/8 text-[#5c727d]"
                        }`}
                      >
                        {page.badge.text}
                      </span>
                    )}
                  </Link>
                </li>
              );
            })}
          </ul>
        </div>
      ))}
    </nav>
  );

  return (
    <div className="min-h-[calc(100vh-3.5rem)] w-full bg-[#f7f8fa] text-[#0b222c]">
      {/* Mobile section bar */}
      <div className="sticky top-14 z-40 flex h-12 items-center justify-between border-b border-[#0b222c]/15 bg-white px-5 lg:hidden">
        <div className="min-w-0 truncate font-mono text-[11px] tracking-[0.08em] text-[#4b616b] uppercase">
          <span className="text-[#1f69eb]">{currentGroup.title}</span>
          <span className="mx-1.5 text-[#0b222c]/30">/</span>
          <span className="text-[#0b222c]">
            {currentPage.shortTitle ?? currentPage.title}
          </span>
        </div>
        <button
          type="button"
          onClick={() => setMobileMenuOpen((v) => !v)}
          aria-expanded={mobileMenuOpen}
          className="ml-3 shrink-0 cursor-pointer border border-[#0b222c]/20 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[10.5px] font-semibold tracking-[0.1em] text-[#0b222c] uppercase"
        >
          {mobileMenuOpen ? "CLOSE" : "MENU"}
        </button>
      </div>

      {/* Mobile full-screen overlay nav drawer */}
      {mobileMenuOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Documentation navigation"
          className="fixed inset-0 z-[60] flex h-[100dvh] flex-col bg-white lg:hidden"
        >
          <div className="flex h-14 shrink-0 items-center justify-between border-b border-[#0b222c]/15 bg-[#040507] px-5 text-white">
            <div className="flex items-center gap-2.5 font-mono text-[11px] tracking-[0.12em] uppercase">
              <span className="h-2 w-2 bg-[#1f69eb]" />
              <span>DOCS NAVIGATION</span>
            </div>
            <button
              type="button"
              onClick={() => setMobileMenuOpen(false)}
              className="cursor-pointer border border-white/25 bg-white/[0.08] px-3 py-1.5 font-mono text-[11px] font-semibold tracking-[0.1em] text-white uppercase active:bg-[#1f69eb]"
            >
              CLOSE ✕
            </button>
          </div>
          <div className="flex-1 overflow-y-auto overscroll-contain px-6 py-6 pb-16">
            {sidebarContent}
          </div>
        </div>
      )}

      <div className="mx-auto flex max-w-[1440px] bg-white xl:border-x xl:border-[#0b222c]/15">
        {/* Desktop left sidebar */}
        <aside className="hidden w-[272px] shrink-0 border-r border-[#0b222c]/15 bg-[#fafbfc] lg:block">
          <div className="sticky top-14 max-h-[calc(100vh-3.5rem)] overflow-y-auto px-6 py-8">
            {sidebarContent}
          </div>
        </aside>

        {/* Main article */}
        <main className="min-w-0 flex-1 overflow-x-clip px-6 py-10 sm:px-10 lg:px-14 lg:py-12">
          <div className="mx-auto max-w-[780px]">
            {/* Breadcrumb */}
            <div className="inline-flex items-center gap-2 border border-[#0b222c]/15 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[10.5px] tracking-[0.12em] text-[#4b616b] uppercase">
              <span className="h-1.5 w-1.5 bg-[#1f69eb]" />
              <span>{currentGroup.code}</span>
              <span className="text-[#0b222c]/30">/</span>
              <span className="text-[#0b222c]">{currentGroup.title}</span>
            </div>

            {/* Title & Description */}
            <h1 className="mt-5 text-[32px] leading-[1.1] font-medium tracking-[-0.03em] text-[#0b222c] sm:text-[40px]">
              {currentPage.title}
            </h1>
            <p className="mt-3.5 text-[16.5px] leading-[1.6] text-[#4b616b]">
              {currentPage.description}
            </p>

            <div className="my-8 border-t border-[#0b222c]/12" />

            {/* Body */}
            <article>{children}</article>

            {/* Prev / Next footer */}
            <div className="mt-14 grid grid-cols-1 gap-4 border-t border-[#0b222c]/15 pt-8 sm:grid-cols-2">
              {prevPage ? (
                <Link
                  href={`/docs/${prevPage.slug}`}
                  className="group border border-[#0b222c]/15 bg-[#fafbfc] p-4 transition-colors hover:border-[#1f69eb] hover:bg-[#f3f7ff]"
                >
                  <div className="font-mono text-[10px] tracking-[0.12em] text-[#4b616b] uppercase">
                    ← PREVIOUS
                  </div>
                  <div className="mt-1.5 text-[15px] font-medium text-[#0b222c] group-hover:text-[#1f69eb]">
                    {prevPage.shortTitle ?? prevPage.title}
                  </div>
                </Link>
              ) : (
                <div />
              )}

              {nextPage ? (
                <Link
                  href={`/docs/${nextPage.slug}`}
                  className="group border border-[#0b222c]/15 bg-[#fafbfc] p-4 text-right transition-colors hover:border-[#1f69eb] hover:bg-[#f3f7ff]"
                >
                  <div className="font-mono text-[10px] tracking-[0.12em] text-[#4b616b] uppercase">
                    NEXT →
                  </div>
                  <div className="mt-1.5 text-[15px] font-medium text-[#0b222c] group-hover:text-[#1f69eb]">
                    {nextPage.shortTitle ?? nextPage.title}
                  </div>
                </Link>
              ) : (
                <div />
              )}
            </div>
          </div>
        </main>

        {/* Right "On This Page" ToC */}
        <aside className="hidden w-[236px] shrink-0 border-l border-[#0b222c]/15 bg-[#fafbfc] xl:block">
          <div className="sticky top-14 max-h-[calc(100vh-3.5rem)] overflow-y-auto px-5 py-8">
            <div className="font-mono text-[10.5px] font-semibold tracking-[0.12em] text-[#4b616b] uppercase">
              ON THIS PAGE
            </div>
            {headings.length > 0 ? (
              <ul className="mt-3 space-y-2 border-l border-[#0b222c]/12">
                {headings.map((h) => (
                  <li key={h.id}>
                    <a
                      href={`#${h.id}`}
                      className={`-ml-px block border-l-2 border-transparent text-[12.5px] leading-[1.4] text-[#4b616b] transition-colors hover:border-[#1f69eb] hover:text-[#1f69eb] ${
                        h.level === 3 ? "pl-5" : "pl-3"
                      }`}
                    >
                      {h.text}
                    </a>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="mt-3 text-xs text-[#6a7f8a]">Overview</p>
            )}
          </div>
        </aside>
      </div>
    </div>
  );
}
