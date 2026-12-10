"use client";

import type { ReactNode } from "react";

type Language = "ts" | "bash";

const TS_KEYWORDS = new Set([
  "import",
  "from",
  "export",
  "default",
  "async",
  "await",
  "const",
  "let",
  "var",
  "function",
  "return",
  "type",
  "interface",
  "new",
  "if",
  "else",
  "true",
  "false",
  "null",
  "undefined",
]);

const BASH_COMMANDS = new Set([
  "npx",
  "npm",
  "node",
  "bun",
  "sudo",
  "git",
  "cp",
  "systemctl",
  "run",
  "init",
  "clone",
  "daemon-reload",
  "enable",
]);

function highlightTs(code: string): ReactNode[] {
  const tokenRegex =
    /(\/\/[^\n]*|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`|\b\d+(?:\.\d+)?\b|<\/?[a-z][a-zA-Z0-9]*|\b[A-Za-z_$][A-Za-z0-9_$]*\b)/g;

  const nodes: ReactNode[] = [];
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let key = 0;

  while ((match = tokenRegex.exec(code)) !== null) {
    if (match.index > lastIndex) {
      nodes.push(
        <span key={key++} className="text-zinc-400">
          {code.slice(lastIndex, match.index)}
        </span>
      );
    }

    const token = match[0];
    const nextChar = code[match.index + token.length];
    let className = "text-zinc-100";

    if (token.startsWith("//")) {
      className = "text-zinc-500 italic";
    } else if (
      token.startsWith('"') ||
      token.startsWith("'") ||
      token.startsWith("`")
    ) {
      className = "text-[#c4f86b]";
    } else if (token.startsWith("<")) {
      className = "text-amber-300";
    } else if (/^\d/.test(token)) {
      className = "text-amber-300";
    } else if (TS_KEYWORDS.has(token)) {
      className = "text-[#c084fc]";
    } else if (/^[A-Z]/.test(token)) {
      className = "text-[#67e8f9]";
    } else if (nextChar === "(") {
      className = "text-[#7fb2ff]";
    }

    nodes.push(
      <span key={key++} className={className}>
        {token}
      </span>
    );

    lastIndex = match.index + token.length;
  }

  if (lastIndex < code.length) {
    nodes.push(
      <span key={key++} className="text-zinc-400">
        {code.slice(lastIndex)}
      </span>
    );
  }

  return nodes;
}

function highlightBash(code: string): ReactNode[] {
  const tokenRegex =
    /(#[^\n]*|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\b[A-Z][A-Z0-9_]+=(?=\S)|--?[a-zA-Z0-9-]+|\b[a-zA-Z0-9_@/.:-]+\b)/g;

  const nodes: ReactNode[] = [];
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let key = 0;

  while ((match = tokenRegex.exec(code)) !== null) {
    if (match.index > lastIndex) {
      nodes.push(
        <span key={key++} className="text-zinc-400">
          {code.slice(lastIndex, match.index)}
        </span>
      );
    }

    const token = match[0];
    let className = "text-zinc-200";

    if (token.startsWith("#")) {
      className = "text-zinc-500 italic";
    } else if (token.startsWith('"') || token.startsWith("'")) {
      className = "text-[#c4f86b]";
    } else if (token.endsWith("=")) {
      className = "text-amber-300";
    } else if (token.startsWith("-")) {
      className = "text-[#67e8f9]";
    } else if (BASH_COMMANDS.has(token)) {
      className = "text-[#7fb2ff]";
    }

    nodes.push(
      <span key={key++} className={className}>
        {token}
      </span>
    );

    lastIndex = match.index + token.length;
  }

  if (lastIndex < code.length) {
    nodes.push(
      <span key={key++} className="text-zinc-400">
        {code.slice(lastIndex)}
      </span>
    );
  }

  return nodes;
}

export function CodeBlock({
  code,
  language = "ts",
}: {
  code: string;
  language?: Language;
}) {
  return (
    <pre className="flex-1 overflow-x-auto p-5 font-mono text-[12.5px] leading-[1.7] sm:p-6">
      <code>{language === "bash" ? highlightBash(code) : highlightTs(code)}</code>
    </pre>
  );
}
