export type BufferedPage = { raw: Buffer; gzip?: Promise<Buffer> };

// Followers often wake together. Share only the bytes, never headers or response
// state. A different page evicts the previous one, even within the same turn.
export function createPageEncoder() {
  let last: { rows: string[]; tail: string | null; page: BufferedPage } | undefined;
  return (rows: string[], tail: string | null, share: boolean): BufferedPage => {
    const prev = last;
    if (
      share && prev && prev.tail === tail && prev.rows.length === rows.length &&
      rows.every((row, i) => row === prev.rows[i])
    ) return prev.page;

    const items = rows.join(",");
    const suffix = tail ? (rows.length ? "," : "") + tail : "";
    const page = { raw: Buffer.from(`[${items}${suffix}]`) };
    if (share) {
      if (!last) setImmediate(() => { last = undefined; });
      last = { rows: rows.slice(), tail, page };
    }
    return page;
  };
}
