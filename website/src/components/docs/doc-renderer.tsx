import Link from "next/link";
import type { ReactNode } from "react";
import type { DocBlock } from "@/lib/docs/types";
import { DocCode } from "./doc-code";

/**
 * Lightweight inline formatter supporting:
 * - `inline code`
 * - **bold**
 * - [label](href)
 */
function renderInline(text: string): ReactNode[] {
  const regex = /(`[^`]+`|\*\*[^*]+\*\*|\[[^\]]+\]\([^)]+\))/g;
  const parts: ReactNode[] = [];
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let key = 0;

  while ((match = regex.exec(text)) !== null) {
    if (match.index > lastIndex) {
      parts.push(text.slice(lastIndex, match.index));
    }

    const token = match[0];
    if (token.startsWith("`")) {
      parts.push(
        <code
          key={key++}
          className="border border-[#0b222c]/12 bg-[#f1f4f8] px-1.5 py-0.5 font-mono text-[0.86em] text-[#0b222c]"
        >
          {token.slice(1, -1)}
        </code>
      );
    } else if (token.startsWith("**")) {
      const inner = token.slice(2, -2);
      parts.push(
        <strong key={key++} className="font-semibold text-[#0b222c]">
          {inner.includes("`") ? renderInline(inner) : inner}
        </strong>
      );
    } else if (token.startsWith("[")) {
      const m = token.match(/^\[([^\]]+)\]\(([^)]+)\)$/);
      if (m) {
        const [, label, href] = m;
        const isExternal = href.startsWith("http");
        if (isExternal) {
          parts.push(
            <a
              key={key++}
              href={href}
              target="_blank"
              rel="noreferrer"
              className="font-medium text-[#1f69eb] underline decoration-[#1f69eb]/40 underline-offset-4 hover:decoration-[#1f69eb]"
            >
              {label}
            </a>
          );
        } else {
          parts.push(
            <Link
              key={key++}
              href={href}
              className="font-medium text-[#1f69eb] underline decoration-[#1f69eb]/40 underline-offset-4 hover:decoration-[#1f69eb]"
            >
              {label}
            </Link>
          );
        }
      }
    }

    lastIndex = match.index + token.length;
  }

  if (lastIndex < text.length) {
    parts.push(text.slice(lastIndex));
  }

  return parts;
}

const CALLOUT_STYLES = {
  note: {
    border: "border-[#1f69eb]/35",
    bg: "bg-[#f3f7ff]",
    badge: "bg-[#1f69eb] text-white",
    label: "NOTE",
  },
  tip: {
    border: "border-[#082919]/25",
    bg: "bg-[#f4fbed]",
    badge: "bg-[#082919] text-[#c4f86b]",
    label: "TIP",
  },
  warning: {
    border: "border-[#eb3615]/35",
    bg: "bg-[#fff5f3]",
    badge: "bg-[#eb3615] text-white",
    label: "IMPORTANT",
  },
} as const;

export function DocRenderer({ blocks }: { blocks: DocBlock[] }) {
  return (
    <div className="space-y-5">
      {blocks.map((block, idx) => {
        switch (block.type) {
          case "heading":
            if (block.level === 2) {
              return (
                <h2
                  key={idx}
                  id={block.id}
                  className="scroll-mt-24 border-t border-[#0b222c]/12 pt-8 text-[24px] leading-[1.2] font-medium tracking-[-0.025em] text-[#0b222c] first:border-t-0 first:pt-0 sm:text-[27px]"
                >
                  <a
                    href={`#${block.id}`}
                    className="group inline-flex items-center gap-2 hover:text-[#1f69eb]"
                  >
                    <span>{block.text}</span>
                    <span className="font-mono text-sm text-[#1f69eb] opacity-0 transition-opacity group-hover:opacity-100">
                      #
                    </span>
                  </a>
                </h2>
              );
            }
            return (
              <h3
                key={idx}
                id={block.id}
                className="scroll-mt-24 flex flex-wrap items-baseline gap-2 pt-4 text-[18px] leading-[1.3] font-medium tracking-[-0.015em] text-[#0b222c]"
              >
                <a
                  href={`#${block.id}`}
                  className="group inline-flex items-center gap-1.5 hover:text-[#1f69eb]"
                >
                  <span>{block.text}</span>
                  <span className="font-mono text-xs text-[#1f69eb] opacity-0 transition-opacity group-hover:opacity-100">
                    #
                  </span>
                </a>
                {block.suffixLink && (
                  <span className="text-[14px] font-normal text-[#4b616b]">
                    {block.suffixLink.prefix}
                    <Link
                      href={block.suffixLink.href}
                      className="font-medium text-[#1f69eb] underline decoration-[#1f69eb]/40 underline-offset-4 hover:decoration-[#1f69eb]"
                    >
                      {block.suffixLink.label}
                    </Link>
                    {block.suffixLink.suffix}
                  </span>
                )}
              </h3>
            );

          case "paragraph":
            return (
              <p
                key={idx}
                className="text-[15.5px] leading-[1.7] text-[#354b56]"
              >
                {renderInline(block.text)}
              </p>
            );

          case "code":
            return (
              <DocCode
                key={idx}
                code={block.code}
                language={block.language}
                filename={block.filename}
                addedLines={block.addedLines}
              />
            );

          case "callout": {
            const style = CALLOUT_STYLES[block.variant];
            return (
              <div
                key={idx}
                className={`my-6 border ${style.border} ${style.bg} p-5`}
              >
                <div className="flex items-center gap-2.5">
                  <span
                    className={`px-2 py-0.5 font-mono text-[10px] font-semibold tracking-[0.12em] uppercase ${style.badge}`}
                  >
                    {style.label}
                  </span>
                  <span className="text-[14px] font-semibold text-[#0b222c]">
                    {block.title}
                  </span>
                </div>
                <p className="mt-2.5 text-[14.5px] leading-[1.65] text-[#354b56]">
                  {renderInline(block.text)}
                </p>
              </div>
            );
          }

          case "list": {
            const ListTag = block.ordered ? "ol" : "ul";
            return (
              <ListTag
                key={idx}
                className={`space-y-2.5 pl-5 text-[15px] leading-[1.65] text-[#354b56] ${
                  block.ordered ? "list-decimal" : "list-disc"
                } marker:text-[#1f69eb]`}
              >
                {block.items.map((item, itemIdx) => (
                  <li key={itemIdx} className="pl-1">
                    {renderInline(item)}
                  </li>
                ))}
              </ListTag>
            );
          }

          case "table":
            return (
              <div
                key={idx}
                className="my-6 overflow-x-auto border border-[#0b222c]/15 bg-white"
              >
                <table className="w-full border-collapse text-left text-[13.5px]">
                  <thead>
                    <tr className="border-b border-[#0b222c]/15 bg-[#f4f6f9]">
                      {block.headers.map((header, hIdx) => (
                        <th
                          key={hIdx}
                          className="px-4 py-3 font-mono text-[11px] font-semibold tracking-[0.1em] text-[#0b222c] uppercase"
                        >
                          {header}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#0b222c]/10">
                    {block.rows.map((row, rIdx) => (
                      <tr key={rIdx} className="hover:bg-[#f9fafc]">
                        {row.map((cell, cIdx) => (
                          <td
                            key={cIdx}
                            className="px-4 py-3 align-top leading-[1.6] text-[#354b56]"
                          >
                            {renderInline(cell)}
                          </td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            );

          case "cards":
            return (
              <div
                key={idx}
                className="my-6 grid grid-cols-1 gap-px border border-[#0b222c]/15 bg-[#0b222c]/15 sm:grid-cols-2"
              >
                {block.items.map((item) => (
                  <Link
                    key={item.href}
                    href={item.href}
                    className="group flex flex-col justify-between bg-white p-5 transition-colors hover:bg-[#f4f7fd]"
                  >
                    <div>
                      {item.badge && (
                        <div className="font-mono text-[10px] tracking-[0.12em] text-[#1f69eb] uppercase">
                          {item.badge}
                        </div>
                      )}
                      <div className="mt-1.5 flex items-center justify-between gap-2 text-[16px] font-medium text-[#0b222c] group-hover:text-[#1f69eb]">
                        <span>{item.title}</span>
                        <span className="font-mono text-xs transition-transform group-hover:translate-x-0.5">
                          →
                        </span>
                      </div>
                      <p className="mt-2 text-[13.5px] leading-[1.55] text-[#4b616b]">
                        {item.description}
                      </p>
                    </div>
                  </Link>
                ))}
              </div>
            );

          case "metrics":
            return (
              <div
                key={idx}
                className="my-6 grid grid-cols-1 gap-px border border-[#0b222c]/15 bg-[#0b222c]/15 sm:grid-cols-2 lg:grid-cols-3"
              >
                {block.items.map((item, mIdx) => (
                  <div
                    key={mIdx}
                    className={`flex flex-col justify-between p-5 ${
                      item.highlight ? "bg-[#f3f7ff]" : "bg-white"
                    }`}
                  >
                    <div className="font-mono text-[10.5px] font-semibold tracking-[0.12em] text-[#4b616b] uppercase">
                      {item.label}
                    </div>
                    <div
                      className={`mt-2 font-mono text-[26px] leading-[1.1] font-semibold tracking-[-0.03em] tabular-nums ${
                        item.highlight ? "text-[#1f69eb]" : "text-[#0b222c]"
                      }`}
                    >
                      {item.value}
                    </div>
                    <p className="mt-2 text-[12.5px] leading-[1.5] text-[#5a707b]">
                      {renderInline(item.detail)}
                    </p>
                  </div>
                ))}
              </div>
            );

          case "bars":
            return (
              <div
                key={idx}
                className="my-6 border border-[#0b222c]/15 bg-white"
              >
                <div className="border-b border-[#0b222c]/12 bg-[#f4f6f9] px-5 py-3.5">
                  <div className="font-mono text-[11px] font-semibold tracking-[0.1em] text-[#0b222c] uppercase">
                    {block.title}
                  </div>
                  {block.subtitle && (
                    <p className="mt-1 text-[12.5px] text-[#5a707b]">
                      {block.subtitle}
                    </p>
                  )}
                </div>
                <div className="divide-y divide-[#0b222c]/10">
                  {block.items.map((row, bIdx) => (
                    <div key={bIdx} className="px-5 py-4">
                      <div className="flex flex-wrap items-baseline justify-between gap-2">
                        <div>
                          <span className="text-[14px] font-medium text-[#0b222c]">
                            {row.label}
                          </span>
                          <span className="ml-2 font-mono text-[11.5px] text-[#5a707b]">
                            {row.metricNote}
                          </span>
                        </div>
                        <span className="bg-[#082919] px-2 py-0.5 font-mono text-[10.5px] font-semibold tracking-[0.06em] text-[#c4f86b]">
                          {row.ratioBadge}
                        </span>
                      </div>

                      <div className="mt-3 space-y-2">
                        <div className="flex items-center gap-3">
                          <span className="w-[108px] shrink-0 font-mono text-[11.5px] font-semibold text-[#1f69eb]">
                            electric-ts
                          </span>
                          <div className="h-2.5 flex-1 bg-[#eef2f7]">
                            <div
                              className="h-full bg-[#1f69eb]"
                              style={{ width: `${Math.max(3, Math.min(100, row.tsPct))}%` }}
                            />
                          </div>
                          <span className="w-[128px] shrink-0 text-right font-mono text-[12px] font-semibold text-[#0b222c] tabular-nums">
                            {row.tsValueLabel}
                          </span>
                        </div>

                        <div className="flex items-center gap-3">
                          <span className="w-[108px] shrink-0 font-mono text-[11.5px] text-[#5a707b]">
                            {row.otherLabel}
                          </span>
                          <div className="h-2.5 flex-1 bg-[#eef2f7]">
                            <div
                              className="h-full bg-[#94a3b8]"
                              style={{ width: `${Math.max(3, Math.min(100, row.otherPct))}%` }}
                            />
                          </div>
                          <span className="w-[128px] shrink-0 text-right font-mono text-[12px] text-[#5a707b] tabular-nums">
                            {row.otherValueLabel}
                          </span>
                        </div>
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            );

          case "roadmap":
            return (
              <div
                key={idx}
                className="my-6 divide-y divide-[#0b222c]/15 border border-[#0b222c]/15 bg-white"
              >
                {block.steps.map((row) => {
                  const [primary, secondary] = row.options;
                  if (!primary) return null;
                  return (
                    <div
                      key={row.step}
                      className="flex flex-col sm:flex-row sm:items-stretch"
                    >
                      <Link
                        href={primary.href}
                        className="group flex flex-1 items-center justify-between gap-4 bg-white px-5 py-4 transition-colors hover:bg-[#f4f7fd]"
                      >
                        <div className="flex items-baseline gap-4 min-w-0">
                          <span className="shrink-0 font-mono text-xs font-semibold tracking-[0.1em] text-[#1f69eb]">
                            {row.step}
                          </span>
                          <div className="min-w-0">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="text-[15.5px] font-medium text-[#0b222c] group-hover:text-[#1f69eb]">
                                {primary.title}
                              </span>
                              {primary.pill && (
                                <span className="bg-[#1f69eb]/12 px-1.5 py-0.5 font-mono text-[9px] font-semibold tracking-[0.08em] text-[#1f69eb] uppercase">
                                  {primary.pill.text}
                                </span>
                              )}
                            </div>
                            <p className="mt-0.5 text-[13px] text-[#5a707b]">
                              {primary.description}
                            </p>
                          </div>
                        </div>
                        <span className="shrink-0 font-mono text-xs text-[#4b616b] transition-transform group-hover:translate-x-0.5 group-hover:text-[#1f69eb]">
                          →
                        </span>
                      </Link>

                      {secondary && (
                        <Link
                          href={secondary.href}
                          className="group flex shrink-0 items-center justify-between gap-3 border-t border-[#0b222c]/12 bg-[#f7f8fa] px-4 py-3 text-[#5a707b] transition-colors hover:bg-[#eef2f7] hover:text-[#0b222c] sm:w-[210px] sm:border-t-0 sm:border-l"
                        >
                          <div className="flex items-center gap-2">
                            <span className="text-[13.5px] font-medium">
                              {secondary.title}
                            </span>
                            {secondary.pill && (
                              <span className="bg-[#0b222c]/8 px-1.5 py-0.5 font-mono text-[9px] font-semibold tracking-[0.08em] text-[#5c727d] uppercase">
                                {secondary.pill.text}
                              </span>
                            )}
                          </div>
                          <span className="font-mono text-xs transition-transform group-hover:translate-x-0.5">
                            →
                          </span>
                        </Link>
                      )}
                    </div>
                  );
                })}
              </div>
            );
        }
      })}
    </div>
  );
}
