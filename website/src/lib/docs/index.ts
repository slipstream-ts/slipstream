import { AUTH_GROUP } from "./auth";
import { CLIENTS_GROUP } from "./clients";
import { DESIGN_PHILOSOPHY_GROUP } from "./design-philosophy";
import { GETTING_STARTED_GROUP } from "./getting-started";
import { REFERENCE_GROUP } from "./reference";
import type { DocGroup, DocHeading, DocPage } from "./types";

export const DOC_GROUPS: DocGroup[] = [
  GETTING_STARTED_GROUP,
  AUTH_GROUP,
  CLIENTS_GROUP,
  REFERENCE_GROUP,
  DESIGN_PHILOSOPHY_GROUP,
];

export const ALL_DOCS: DocPage[] = DOC_GROUPS.flatMap((g) => g.pages);

export function getDocBySlug(slug: string): {
  page: DocPage;
  group: DocGroup;
} | null {
  for (const group of DOC_GROUPS) {
    const page = group.pages.find((p) => p.slug === slug);
    if (page) {
      return { page, group };
    }
  }
  return null;
}

export function getAdjacentDocs(slug: string): {
  prev: DocPage | null;
  next: DocPage | null;
} {
  const index = ALL_DOCS.findIndex((p) => p.slug === slug);
  if (index === -1) return { prev: null, next: null };
  return {
    prev: index > 0 ? ALL_DOCS[index - 1] : null,
    next: index < ALL_DOCS.length - 1 ? ALL_DOCS[index + 1] : null,
  };
}

export function getDocHeadings(page: DocPage): DocHeading[] {
  return page.blocks
    .filter(
      (b): b is Extract<(typeof page.blocks)[number], { type: "heading" }> =>
        b.type === "heading"
    )
    .map((h) => ({ id: h.id, level: h.level, text: h.text }));
}
