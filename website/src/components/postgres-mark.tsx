/** Postgres elephant on the same 16x16 pixel grid as the Slipstream S. */
const PIXELS = [
  "................",
  ".EEEE.FFFF.EEEE.",
  "EEEEEFFFFFFEEEEE",
  "EIIEEFFFFFFEEIIE",
  "EIIEFFFFFFFFEIIE",
  "EIIEFWKFFWKFEIIE",
  "EIIEFWKFFWKFEIIE",
  "EEIEFFFFFFFFEIEE",
  ".EEEFFFFFFFFEEE.",
  "..EE.FSFFSF.EE..",
  ".....WFSSFW.....",
  ".....WFFFFW.....",
  "......FSSF......",
  "......FFFF..FF..",
  "......FFFFFFFF..",
  ".......FFFFFF...",
];

const COLORS: Record<string, string> = {
  E: "#336791", // ears
  I: "#234a6b", // inner ears
  F: "#6fa3d0", // face and trunk
  S: "#5488b8", // trunk creases
  W: "#ffffff", // eyes and tusks
  K: "#040507", // pupils
};

export function PostgresMark({ className }: { className?: string }) {
  return (
    <svg
      viewBox="0 0 16 16"
      className={className}
      shapeRendering="crispEdges"
      aria-hidden="true"
    >
      {PIXELS.flatMap((row, y) =>
        [...row.matchAll(/([A-Z])\1*/g)].map((run) => (
          <rect
            key={`${run.index}-${y}`}
            x={run.index}
            y={y}
            width={run[0].length}
            height="1"
            fill={COLORS[run[1]]}
          />
        ))
      )}
    </svg>
  );
}
