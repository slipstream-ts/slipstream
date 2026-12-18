/**
 * Browser-Safe Zero-Dependency Client SDK Entrypoint (`slipstream-ts`).
 *
 * Pure Web-standard `fetch` + `ReadableStream` + `TextDecoder` + `AbortController` —
 * zero `node:*` imports, zero `Buffer`, and zero third-party npm dependencies.
 * Runs in all modern browsers (Vite, Next.js, Astro, Remix), React Native, Cloudflare Workers,
 * Deno, Bun, and Node.js.
 */

export {
  LiveQuery,
  LiveQueryStream,
  createLiveQuery,
  type HeaderValueProvider,
  type LiveQuerySnapshot,
  type LiveQueryStreamOptions,
  type LiveQuerySubscriber,
} from "./live-query-stream.ts";

export {
  FetchBackoffError,
  Shape,
  ShapeStream,
  parseRetryAfterMs,
  type ShapeHeaderValueProvider,
  type ShapeStreamOptions,
  type ShapeStreamParams,
  type ShapeStreamSubscriber,
  type ShapeSubscriber,
} from "./shape-stream.ts";

export {
  CACHE_BUSTER_QUERY_PARAM,
  DEFAULT_LIVE_REQUEST_TIMEOUT_MS,
  EXPIRED_HANDLE_QUERY_PARAM,
  LiveRequestWatchdogTimeoutError,
  MAX_RESETS_WITHOUT_PROGRESS,
  ShapeResetLoopError,
  advanceOffsetMonotonic,
  clearShapeCaches,
  computeRetryDelayMs,
  expiredHandlesCache,
  isRetryableHttpStatus,
  resolveClientUrl,
  type ClientErrorHandler,
  type ClientErrorRetryDirective,
  type ClientHeaderValueProvider,
  type DocumentVisibilityTarget,
} from "./transport.ts";

export {
  computeLiveQueryHookKey,
  computeShapeHookKey,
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

export {
  MessageParser,
  ParserNullValueError,
  defaultParser,
  parsePgArrayLiteral,
  pgArrayParser,
  type ScalarParserFn,
} from "../pg/oids.ts";

export {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  ELECTRIC_HAS_DATA_HEADER,
  EXPOSED_ELECTRIC_HEADERS,
  LIVE_CACHE_BUSTER_HEADER,
  SHAPE_HANDLE_HEADER,
  SHAPE_SCHEMA_HEADER,
  SNAPSHOT_HEADER,
} from "../http/headers.ts";

export {
  isChangeMessage,
  isControlMessage,
  isEventMessage,
  isUpToDateMessage,
  type ChangeMessage,
  type ChangeOperation,
  type ColumnSchema,
  type ControlAction,
  type ControlMessage,
  type EventMessage,
  type LogMode,
  type MovePattern,
  type MoveTag,
  type ReplicaMode,
  type RowData,
  type SerializedExpression,
  type SerializedOrderByClause,
  type ShapeLogMessage,
  type ShapeOffset,
  type ShapeSchema,
  type SnapshotMetadata,
  type SubsetParams,
} from "../types.ts";
