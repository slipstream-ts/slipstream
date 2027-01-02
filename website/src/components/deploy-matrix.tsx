"use client";

import Link from "next/link";
import { AUTHOR } from "@/lib/author";
import { DitherCanvas } from "./dither-canvas";

export function DeployMatrix() {
  return (
    <footer className="w-full border-t border-white/20 bg-[#1f69eb] text-white">
      <div className="h-12 w-full border-b border-white/20">
        <DitherCanvas
          variant="stream"
          fgColor="#ffffff"
          bgColor="#1f69eb"
          pixelSize={3}
          speed={0.9}
        />
      </div>

      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-white/20 md:grid-cols-12">
        <div className="p-8 sm:p-12 md:col-span-7 md:border-r md:border-white/20">
          <div className="font-mono text-xs tracking-[0.14em] text-white/80 uppercase">
            OPEN SOURCE · APACHE-2.0
          </div>
          <div className="mt-3 text-[34px] leading-[1.05] font-medium tracking-[-0.035em] sm:text-[44px]">
            Slipstream
          </div>
          <p className="mt-3 max-w-[440px] text-[15px] leading-[1.55] text-white/85">
            TypeScript Postgres-to-client sync engine for
            Node.js 24+ and Bun.
          </p>
          <p className="mt-6 text-[15px]">
            Built by{" "}
            <a
              href={AUTHOR.url}
              target="_blank"
              rel="noreferrer"
              className="font-medium underline underline-offset-4 hover:no-underline"
            >
              {AUTHOR.name}
            </a>
          </p>
        </div>

        <div className="flex flex-col justify-between p-8 sm:p-12 md:col-span-5">
          <div className="grid grid-cols-2 gap-6 font-mono text-xs">
            <div className="space-y-2.5">
              <div className="text-white/60">SECTIONS</div>
              <Link href="/#setup" className="block hover:underline">
                1-2-3 Setup
              </Link>
              <Link href="/#how-it-works" className="block hover:underline">
                How It Works
              </Link>
              <Link href="/docs" className="block hover:underline">
                Docs
              </Link>
            </div>
            <div className="space-y-2.5">
              <div className="text-white/60">LINKS</div>
              <a
                href="https://slipstream-ts-demo.vercel.app"
                target="_blank"
                rel="noreferrer"
                className="block hover:underline"
              >
                Live Demo ↗
              </a>
              <a
                href="https://github.com/slipstream-ts/slipstream"
                target="_blank"
                rel="noreferrer"
                className="block hover:underline"
              >
                GitHub ↗
              </a>
            </div>
          </div>

          <div className="mt-10 border-t border-white/20 pt-4 font-mono text-[11px] text-white/75">
            NODE.JS 24+ &amp; BUN · SINGLE PROCESS
          </div>
        </div>
      </div>
    </footer>
  );
}
