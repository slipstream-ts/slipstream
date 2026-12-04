/**
 * Byte-size threshold chunking for Shape Logs.
 *
 * Mirrors `Electric.ShapeCache.LogChunker` (`log_chunker.ex`):
 * accumulates serialized JSON byte lengths and marks a chunk boundary
 * whenever `currentChunkByteSize + itemByteSize >= chunkBytesThreshold`.
 */

export const DEFAULT_CHUNK_BYTES_THRESHOLD = 10 * 1024 * 1024; // 10 MB

export type ChunkFitResult =
  | { exceeded: false; chunkBytesSize: number }
  | { exceeded: true; chunkBytesSize: 0 };

/**
 * Checks if adding `newBytesSize` to `currentChunkBytesSize` reaches or exceeds `chunkBytesThreshold`.
 * If exceeded, returns `{ exceeded: true, chunkBytesSize: 0 }` so the caller closes the current chunk
 * at the item's offset and resets the accumulator to `0`.
 */
export function fitIntoChunk(
  newBytesSize: number,
  currentChunkBytesSize: number,
  chunkBytesThreshold: number = DEFAULT_CHUNK_BYTES_THRESHOLD
): ChunkFitResult {
  if (newBytesSize <= 0) {
    return { exceeded: false, chunkBytesSize: currentChunkBytesSize };
  }
  if (currentChunkBytesSize + newBytesSize >= chunkBytesThreshold) {
    return { exceeded: true, chunkBytesSize: 0 };
  }
  return {
    exceeded: false,
    chunkBytesSize: currentChunkBytesSize + newBytesSize,
  };
}
