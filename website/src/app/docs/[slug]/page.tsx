import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { TopNav } from "@/components/top-nav";
import { DeployMatrix } from "@/components/deploy-matrix";
import { DocsShell } from "@/components/docs/docs-shell";
import { DocRenderer } from "@/components/docs/doc-renderer";
import {
  ALL_DOCS,
  DOC_GROUPS,
  getAdjacentDocs,
  getDocBySlug,
  getDocHeadings,
} from "@/lib/docs";

export function generateStaticParams() {
  return ALL_DOCS.map((doc) => ({ slug: doc.slug }));
}

export async function generateMetadata({
  params,
}: {
  params: Promise<{ slug: string }>;
}): Promise<Metadata> {
  const { slug } = await params;
  const result = getDocBySlug(slug);
  if (!result) {
    return { title: "Docs — electric-ts" };
  }
  return {
    title: `${result.page.title} — electric-ts Docs`,
    description: result.page.description,
  };
}

export default async function DocSlugPage({
  params,
}: {
  params: Promise<{ slug: string }>;
}) {
  const { slug } = await params;
  const result = getDocBySlug(slug);
  if (!result) {
    notFound();
  }

  const { page, group } = result;
  const { prev, next } = getAdjacentDocs(slug);
  const headings = getDocHeadings(page);

  return (
    <div className="min-h-screen w-full">
      <TopNav />
      <DocsShell
        groups={DOC_GROUPS}
        currentPage={page}
        currentGroup={group}
        headings={headings}
        prevPage={prev}
        nextPage={next}
      >
        <DocRenderer blocks={page.blocks} />
      </DocsShell>
      <DeployMatrix />
    </div>
  );
}
