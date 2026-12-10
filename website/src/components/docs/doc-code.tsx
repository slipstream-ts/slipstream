"use client";

import { useState } from "react";
import { CodeBlock } from "@/components/code-block";
import type { DocLanguage } from "@/lib/docs/types";

export function DocCode({
  code,
  language,
  filename,
  addedLines,
}: {
  code: string;
  language: DocLanguage;
  filename?: string;
  addedLines?: number[];
}) {
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    navigator.clipboard?.writeText(code);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <div className="-mx-6 my-6 overflow-hidden border-y border-[#0b222c]/20 bg-[#040507] text-white sm:mx-0 sm:border">
      <div className="flex items-center justify-between border-b border-white/12 bg-[#0a0d12] px-4 py-2 font-mono text-[11px] tracking-[0.08em]">
        <div className="flex items-center gap-2.5 text-zinc-400">
          <span className="inline-block h-1.5 w-1.5 bg-[#1f69eb]" />
          <span className="text-zinc-200">
            {filename ?? language.toUpperCase()}
          </span>
          {filename && (
            <span className="text-zinc-500 uppercase">{language}</span>
          )}
        </div>
        <button
          type="button"
          onClick={handleCopy}
          className="cursor-pointer border border-white/15 bg-white/[0.04] px-2.5 py-0.5 text-[10px] tracking-[0.1em] text-zinc-300 uppercase transition-colors hover:border-[#1f69eb] hover:bg-[#1f69eb] hover:text-white"
        >
          {copied ? "COPIED" : "COPY"}
        </button>
      </div>
      <CodeBlock code={code} language={language} addedLines={addedLines} />
    </div>
  );
}
