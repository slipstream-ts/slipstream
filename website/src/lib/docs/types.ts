export type DocLanguage = "ts" | "bash" | "sql" | "json" | "text";

export type DocBlock =
  | {
      type: "heading";
      id: string;
      level: 2 | 3;
      text: string;
      suffixLink?: {
        prefix?: string;
        label: string;
        suffix?: string;
        href: string;
      };
    }
  | {
      type: "paragraph";
      /** Supports inline `code`, **bold**, and [label](href) links. */
      text: string;
    }
  | {
      type: "code";
      language: DocLanguage;
      filename?: string;
      code: string;
      /** 1-indexed line numbers to render with green diff `+` highlighting */
      addedLines?: number[];
    }
  | {
      type: "callout";
      variant: "note" | "tip" | "warning";
      title: string;
      text: string;
    }
  | {
      type: "list";
      ordered?: boolean;
      items: string[];
    }
  | {
      type: "table";
      headers: string[];
      rows: string[][];
    }
  | {
      type: "cards";
      items: {
        title: string;
        description: string;
        href: string;
        badge?: string;
      }[];
    }
  | {
      type: "metrics";
      items: {
        label: string;
        value: string;
        detail: string;
        highlight?: boolean;
      }[];
    }
  | {
      type: "bars";
      title: string;
      subtitle?: string;
      items: {
        label: string;
        metricNote: string;
        tsValueLabel: string;
        tsPct: number;
        otherLabel: string;
        otherValueLabel: string;
        otherPct: number;
        ratioBadge: string;
      }[];
    }
  | {
      type: "roadmap";
      steps: {
        step: string;
        options: {
          title: string;
          description: string;
          href: string;
          pill?: {
            text: string;
            variant: "recommended" | "muted";
          };
        }[];
      }[];
    };

export interface DocPage {
  slug: string;
  groupId: string;
  title: string;
  shortTitle?: string;
  badge?: {
    text: string;
    variant: "recommended" | "muted";
  };
  description: string;
  blocks: DocBlock[];
}

export interface DocGroup {
  id: string;
  code: string;
  title: string;
  pages: DocPage[];
}

export interface DocHeading {
  id: string;
  level: 2 | 3;
  text: string;
}
