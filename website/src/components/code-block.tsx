"use client";

import type { ReactNode } from "react";

type Language = "ts" | "bash" | "sql" | "json" | "text";

const SQL_KEYWORDS = new Set([
  "SELECT",
  "FROM",
  "WHERE",
  "AND",
  "OR",
  "NOT",
  "IN",
  "IS",
  "NULL",
  "TRUE",
  "FALSE",
  "ALTER",
  "SYSTEM",
  "SET",
  "TABLE",
  "CREATE",
  "ROLE",
  "WITH",
  "LOGIN",
  "REPLICATION",
  "PASSWORD",
  "GRANT",
  "ON",
  "TO",
  "SHOW",
  "REPLICA",
  "IDENTITY",
  "FULL",
  "ANY",
  "ORDER",
  "BY",
  "LIMIT",
  "OFFSET",
  "ASC",
  "DESC",
  "AS",
  "JOIN",
  "LEFT",
  "INNER",
]);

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

function highlightSql(code: string): ReactNode[] {
  const tokenRegex =
    /(--[^\n]*|'(?:''|[^'])*'|"(?:[^"\\]|\\.)*"|\$\d+|\b\d+(?:\.\d+)?\b|\b[A-Za-z_][A-Za-z0-9_]*\b)/g;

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

    if (token.startsWith("--")) {
      className = "text-zinc-500 italic";
    } else if (token.startsWith("'") || token.startsWith('"')) {
      className = "text-[#c4f86b]";
    } else if (token.startsWith("$") || /^\d/.test(token)) {
      className = "text-amber-300";
    } else if (SQL_KEYWORDS.has(token.toUpperCase())) {
      className = "text-[#c084fc]";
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

function highlightJson(code: string): ReactNode[] {
  const tokenRegex =
    /("(?:\\.|[^"\\])*"(?=\s*:)|"(?:\\.|[^"\\])*"|\b(?:true|false|null)\b|-?\b\d+(?:\.\d+)?\b)/g;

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
    const after = code.slice(match.index + token.length);
    let className = "text-zinc-200";

    if (token.startsWith('"')) {
      className = /^\s*:/.test(after) ? "text-[#7fb2ff]" : "text-[#c4f86b]";
    } else if (token === "true" || token === "false" || token === "null") {
      className = "text-[#c084fc]";
    } else {
      className = "text-amber-300";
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

function highlightLine(code: string, language: Language): ReactNode[] {
  if (language === "text") {
    return [<span key="t" className="text-zinc-200">{code}</span>];
  }
  return language === "bash"
    ? highlightBash(code)
    : language === "sql"
      ? highlightSql(code)
      : language === "json"
        ? highlightJson(code)
        : highlightTs(code);
}

export function CodeBlock({
  code,
  language = "ts",
  addedLines,
}: {
  code: string;
  language?: Language;
  addedLines?: number[];
}) {
  if (addedLines && addedLines.length > 0) {
    const addedSet = new Set(addedLines);
    const lines = code.split("\n");
    return (
      <pre className="flex-1 overflow-x-auto py-5 font-mono text-[12.5px] leading-[1.7] sm:py-6">
        <code className="block min-w-max">
          {lines.map((line, i) => {
            const lineNum = i + 1;
            const isAdded = addedSet.has(lineNum);
            return (
              <div
                key={lineNum}
                className={
                  isAdded
                    ? "flex border-l-2 border-[#c4f86b] bg-[#c4f86b]/[0.09] pr-5 sm:pr-6"
                    : "flex border-l-2 border-transparent pr-5 sm:pr-6"
                }
              >
                <span
                  aria-hidden="true"
                  className={`inline-block w-8 shrink-0 select-none pl-3 text-left ${
                    isAdded ? "font-semibold text-[#c4f86b]" : "text-transparent"
                  }`}
                >
                  {isAdded ? "+" : " "}
                </span>
                <span className="flex-1 whitespace-pre">
                  {line.length > 0 ? highlightLine(line, language) : " "}
                </span>
              </div>
            );
          })}
        </code>
      </pre>
    );
  }

  return (
    <pre
      className={`flex-1 overflow-x-auto p-5 font-mono text-[12.5px] leading-[1.7] sm:p-6 ${
        language === "text" ? "whitespace-pre-wrap" : ""
      }`}
    >
      <code>{highlightLine(code, language)}</code>
    </pre>
  );
}
