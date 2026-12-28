import { electricCollectionOptions } from "@tanstack/electric-db-collection";
import { createCollection } from "@tanstack/react-db";
import {
  createTodoAction,
  deleteTodosAction,
  updateTodoAction,
} from "../app/actions/todos.ts";
import type { Todo } from "../generated/prisma/browser.ts";

export interface SyncStatusSnapshot {
  status: "connecting" | "live" | "error";
  txid?: number;
  pulseKey: number;
  errorMessage?: string;
}

export function createTodosCollection(options: {
  slipstreamUrl: string;
  listId: string;
  listToken: string;
  onSyncActivity?: (patch: Partial<SyncStatusSnapshot>) => void;
}) {
  return createCollection(
    electricCollectionOptions<Todo>({
      id: `todos-${options.listId}`,
      getKey: (item) => item.id,
      shapeOptions: {
        url: new URL("/v1/query", options.slipstreamUrl).href,
        headers: {
          authorization: `Bearer ${options.listToken}`,
        },
        params: {
          sql: "SELECT id, list_id, title, completed, priority, tag, created_at FROM todos",
        },
        liveSse: true,
        parser: {
          // Live SQL sends JSON booleans. The collection defaults to Postgres text.
          bool: (value: boolean | string) =>
            value === true || value === "true" || value === "t",
          timestamptz: (date: string) => new Date(date),
          timestamp: (date: string) => new Date(date),
        },
        onError: (err) => {
          options.onSyncActivity?.({
            status: "error",
            errorMessage: err instanceof Error ? err.message : String(err),
          });
        },
      },
      onInsert: async ({ transaction, collection }) => {
        const results = await Promise.all(
          transaction.mutations.map((m) =>
            createTodoAction(
              {
                id: m.modified.id,
                title: m.modified.title,
                completed: m.modified.completed,
                priority: m.modified.priority,
                tag: m.modified.tag,
                created_at: m.modified.created_at,
              },
              options.listToken
            )
          )
        );
        await Promise.all(
          results.map((r) => collection.utils.awaitTxId(r.txid))
        );
        const latestTxid = results[results.length - 1]?.txid;
        if (latestTxid !== undefined) {
          options.onSyncActivity?.({ status: "live", txid: latestTxid });
        }
      },
      onUpdate: async ({ transaction, collection }) => {
        const results = await Promise.all(
          transaction.mutations.map((m) =>
            updateTodoAction(
              m.original.id,
              {
                title: m.changes.title,
                completed: m.changes.completed,
                priority: m.changes.priority,
                tag: m.changes.tag,
              },
              options.listToken
            )
          )
        );
        await Promise.all(
          results.map((r) => collection.utils.awaitTxId(r.txid))
        );
        const latestTxid = results[results.length - 1]?.txid;
        if (latestTxid !== undefined) {
          options.onSyncActivity?.({ status: "live", txid: latestTxid });
        }
      },
      onDelete: async ({ transaction, collection }) => {
        const ids = transaction.mutations.map((m) => m.original.id);
        const result = await deleteTodosAction(ids, options.listToken);
        await collection.utils.awaitTxId(result.txid);
        options.onSyncActivity?.({ status: "live", txid: result.txid });
      },
    })
  );
}

export type TodosCollection = ReturnType<typeof createTodosCollection>;
