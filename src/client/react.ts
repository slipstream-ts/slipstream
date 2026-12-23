/**
 * React 18 / 19 Hooks Entrypoint (`slipstream-ts/react`).
 *
 * Usage:
 * ```tsx
 * import { useLiveQuery } from "slipstream-ts/react";
 *
 * const { rows, isLoading, error } = useLiveQuery<{ id: number; total: number }>({
 *   url: "/api/slipstream/v1/query",
 *   sql: "SELECT u.id, COALESCE(SUM(o.amount), 0) AS total FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.org_id = $1 GROUP BY u.id",
 *   params: [orgId],
 * });
 * ```
 */

// @ts-ignore - "react" is an optional peerDependency for React / Next.js / Vite consumers
import * as ReactRuntime from "react";
import type { RowData } from "../types.ts";
import {
  createSlipstreamReactHooks,
  preloadLiveQuery,
  preloadShape,
  type SlipstreamReactHooks,
  type MinimalReactRuntime,
  type PreloadOptions,
  type ShapeSnapshot,
  type UseLiveQueryOptions,
  type UseShapeOptions,
} from "./hooks-factory.ts";
import type { LiveQuerySnapshot } from "./live-query-stream.ts";
import { clearShapeCaches } from "./transport.ts";

const hooks = createSlipstreamReactHooks(
  ReactRuntime as unknown as MinimalReactRuntime
);

export function useLiveQuery<
  T extends RowData = RowData,
  Selection = LiveQuerySnapshot<T>,
>(options: UseLiveQueryOptions<T, Selection>): Selection {
  return hooks.useLiveQuery<T, Selection>(options);
}

export function useShape<
  T extends RowData = RowData,
  Selection = ShapeSnapshot<T>,
>(options: UseShapeOptions<T, Selection>): Selection {
  return hooks.useShape<T, Selection>(options);
}

export { clearShapeCaches, preloadLiveQuery, preloadShape };

export type {
  SlipstreamReactHooks,
  LiveQuerySnapshot,
  PreloadOptions,
  ShapeSnapshot,
  UseLiveQueryOptions,
  UseShapeOptions,
};
