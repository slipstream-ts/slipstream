"use client";

import { useEffect, useRef } from "react";

// Ordered 8x8 Bayer threshold matrix (0..63) for crisp stippled dithering
const BAYER_8X8 = new Uint8Array([
   0, 32,  8, 40,  2, 34, 10, 42,
  48, 16, 56, 24, 50, 18, 58, 26,
  12, 44,  4, 36, 14, 46,  6, 38,
  60, 28, 52, 20, 62, 30, 54, 22,
   3, 35, 11, 43,  1, 33,  9, 41,
  51, 19, 59, 27, 49, 17, 57, 25,
  15, 47,  7, 39, 13, 45,  5, 37,
  63, 31, 55, 23, 61, 29, 53, 21,
]);

function hexToRgb(hex: string): [number, number, number] {
  const clean = hex.replace("#", "");
  const int = parseInt(clean, 16);
  return [(int >> 16) & 255, (int >> 8) & 255, int & 255];
}

export interface DitherCanvasProps {
  variant?: "wave" | "orbital" | "stream" | "corner";
  fgColor?: string;
  bgColor?: string;
  transparentBg?: boolean;
  pixelSize?: number;
  speed?: number;
  pulseBoost?: number;
  className?: string;
}

export function DitherCanvas({
  variant = "wave",
  fgColor = "#1f69eb",
  bgColor = "#ffffff",
  transparentBg = false,
  pixelSize = 3,
  speed = 1,
  pulseBoost = 0,
  className = "",
}: DitherCanvasProps) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const pulseRef = useRef(pulseBoost);
  pulseRef.current = pulseBoost;

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext("2d", { alpha: transparentBg });
    if (!ctx) return;

    const [fgR, fgG, fgB] = hexToRgb(fgColor);
    const [bgR, bgG, bgB] = hexToRgb(bgColor);

    let width = 0;
    let height = 0;
    let cols = 0;
    let rows = 0;
    let offscreen: HTMLCanvasElement | null = null;
    let offCtx: CanvasRenderingContext2D | null = null;
    let imageData: ImageData | null = null;

    const resize = () => {
      const rect = canvas.getBoundingClientRect();
      const nextW = Math.max(1, Math.floor(rect.width));
      const nextH = Math.max(1, Math.floor(rect.height));
      if (nextW === width && nextH === height) return;
      width = nextW;
      height = nextH;
      canvas.width = width;
      canvas.height = height;
      cols = Math.max(1, Math.ceil(width / pixelSize));
      rows = Math.max(1, Math.ceil(height / pixelSize));

      offscreen = document.createElement("canvas");
      offscreen.width = cols;
      offscreen.height = rows;
      offCtx = offscreen.getContext("2d");
      if (offCtx) {
        imageData = offCtx.createImageData(cols, rows);
      }
      ctx.imageSmoothingEnabled = false;
    };

    resize();
    const ro = new ResizeObserver(resize);
    ro.observe(canvas);

    let visible = true;
    const io = new IntersectionObserver(
      (entries) => {
        visible = entries[0]?.isIntersecting ?? true;
      },
      { threshold: 0.01 }
    );
    io.observe(canvas);

    const reducedMotion = window.matchMedia(
      "(prefers-reduced-motion: reduce)"
    ).matches;

    let rafId = 0;
    const start = performance.now();

    const renderFrame = (now: number) => {
      if (visible && imageData && offCtx && offscreen) {
        const t = ((now - start) * 0.001 * speed);
        const data = imageData.data;
        const boost = pulseRef.current;

        for (let y = 0; y < rows; y++) {
          const ny = y / rows;
          const by = (y & 7) << 3;
          for (let x = 0; x < cols; x++) {
            const nx = x / cols;
            let intensity = 0;

            if (variant === "wave") {
              const w1 = Math.sin(nx * 6.5 - t * 1.35 + Math.cos(ny * 4.2 + t * 0.7) * 1.4);
              const w2 = Math.cos(ny * 7.5 + nx * 3.1 - t * 0.95);
              const ridge = Math.sin((nx + ny) * 9.0 - t * 1.8) * 0.25;
              const edgeFade = Math.min(1, nx * 1.65) * (0.32 + 0.68 * (1 - Math.abs(ny - 0.5) * 1.15));
              intensity = ((w1 * 0.5 + w2 * 0.35 + ridge) * 0.5 + 0.52) * edgeFade + boost * 0.22;
            } else if (variant === "orbital") {
              const dx = nx - 0.5;
              const dy = ny - 0.5;
              const dist = Math.sqrt(dx * dx + dy * dy) * 2;
              const angle = Math.atan2(dy, dx);
              const ring = Math.exp(-Math.pow((dist - 0.58) * 3.4, 2));
              const core = Math.max(0, 1 - dist * 1.55) * 0.65;
              const spiral = Math.sin(angle * 4 - t * 2.4 + dist * 7.0) * 0.5 + 0.5;
              intensity = ring * (0.45 + 0.55 * spiral) + core * (0.5 + 0.5 * Math.sin(t * 2.2 - dist * 6)) + boost * 0.35;
            } else if (variant === "stream") {
              const band = Math.sin(nx * 14.0 - t * 2.8 + Math.sin(ny * 5.0) * 1.1) * 0.5 + 0.5;
              const vertical = 1 - Math.abs(ny - 0.5) * 1.25;
              intensity = band * Math.max(0.15, vertical) * 0.88 + boost * 0.2;
            } else {
              // corner diagonal dither gradient (Unusual "How we work" card block)
              const diag = (nx * 0.85 + ny * 0.85) * 0.72;
              const ripple = Math.sin(nx * 10 - t * 1.6) * Math.cos(ny * 10 + t * 1.2) * 0.22;
              intensity = Math.max(0, diag + ripple - 0.12);
            }

            const threshold = (BAYER_8X8[by + (x & 7)] + 0.5) / 64;
            const on = intensity > threshold;
            const idx = (y * cols + x) * 4;

            if (on) {
              data[idx] = fgR;
              data[idx + 1] = fgG;
              data[idx + 2] = fgB;
              data[idx + 3] = 255;
            } else if (transparentBg) {
              data[idx] = 0;
              data[idx + 1] = 0;
              data[idx + 2] = 0;
              data[idx + 3] = 0;
            } else {
              data[idx] = bgR;
              data[idx + 1] = bgG;
              data[idx + 2] = bgB;
              data[idx + 3] = 255;
            }
          }
        }

        offCtx.putImageData(imageData, 0, 0);
        ctx.clearRect(0, 0, width, height);
        ctx.imageSmoothingEnabled = false;
        ctx.drawImage(offscreen, 0, 0, cols, rows, 0, 0, cols * pixelSize, rows * pixelSize);
      }

      if (!reducedMotion) {
        rafId = requestAnimationFrame(renderFrame);
      }
    };

    rafId = requestAnimationFrame(renderFrame);

    return () => {
      cancelAnimationFrame(rafId);
      ro.disconnect();
      io.disconnect();
    };
  }, [variant, fgColor, bgColor, transparentBg, pixelSize, speed]);

  return (
    <canvas
      ref={canvasRef}
      aria-hidden="true"
      className={`block h-full w-full select-none ${className}`}
    />
  );
}
