/**
 * React 18 / 19 Hooks Entrypoint (`electric-ts/react`).
 *
 * Usage:
 * ```tsx
 * import { useLiveQuery } from "electric-ts/react";
 *
 * const { rows, isLoading, error } = useLiveQuery<{ id: number; total: number }>({
 *   url: "/api/electric/v1/query",
 *   sql: "SELECT u.id, COALESCE(SUM(o.amount), 0) AS total FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE u.org_id = $1 GROUP BY u.id",
 *   params: [orgId],
 *   liveSse: true,
 * });
 * ```
 */

// @ts-ignore - "react" is an optional peerDependency for React / Next.js / Vite consumers
import * as ReactRuntime from "react";
import type { RowData } from "../types.ts";
import {
  createElectricReactHooks,
  preloadLiveQuery,
  preloadShape,
  type ElectricReactHooks,
  type MinimalReactRuntime,
  type PreloadOptions,
  type ShapeSnapshot,
  type UseLiveQueryOptions,
  type UseShapeOptions,
} from "./hooks-factory.ts";
import type { LiveQuerySnapshot } from "./live-query-stream.ts";
import { clearShapeCaches } from "./transport.ts";

const hooks = createElectricReactHooks(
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
  ElectricReactHooks,
  LiveQuerySnapshot,
  PreloadOptions,
  ShapeSnapshot,
  UseLiveQueryOptions,
  UseShapeOptions,
};
