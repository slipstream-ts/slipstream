// The Slipstream "S" on a 16x16 pixel grid. `app/icon.svg` draws the same shape.
const RIBBON =
  "M5 1h7v1h-7zM4 2h8v1h-8zM3 3h9v1h-9zM3 4h4v1h-4zM3 5h5v1h-5zM3 6h10v1h-10zM4 7h10v1h-10zM5 8h10v1h-10zM8 9h7v1h-7zM11 10h4v1h-4zM1 11h1v1h-1zM3 11h1v1h-1zM5 11h1v1h-1zM7 11h1v1h-1zM9 11h6v1h-6zM0 12h1v1h-1zM2 12h1v1h-1zM4 12h1v1h-1zM6 12h1v1h-1zM8 12h7v1h-7zM1 13h1v1h-1zM3 13h1v1h-1zM5 13h1v1h-1zM7 13h7v1h-7zM0 14h1v1h-1zM2 14h1v1h-1zM4 14h1v1h-1zM6 14h1v1h-1zM8 14h5v1h-5z";

export function SlipstreamMark({
  className = "",
  onBlue = false,
}: {
  className?: string;
  /** All white, for use on the cobalt brand tile. */
  onBlue?: boolean;
}) {
  return (
    <svg
      viewBox="0 0 16 16"
      className={className}
      shapeRendering="crispEdges"
      aria-hidden="true"
    >
      <path fill={onBlue ? "#ffffff" : "#1f69eb"} d={RIBBON} />
      <rect x="12" y="1" width="3" height="3" fill="#ffffff" />
    </svg>
  );
}
