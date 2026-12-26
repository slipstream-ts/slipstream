import type { Metadata } from "next";
import { GeistSans } from "geist/font/sans";
import { GeistMono } from "geist/font/mono";
import { AUTHOR } from "@/lib/author";
import "./globals.css";

export const metadata: Metadata = {
  title: "Slipstream — Own Your Postgres Sync Engine",
  description:
    "TypeScript & Node 24 Postgres sync engine with built-in auth, row-level scoping, and node:sqlite persistence.",
  authors: [AUTHOR],
  creator: AUTHOR.name,
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html
      lang="en"
      data-scroll-behavior="smooth"
      className={`${GeistSans.variable} ${GeistMono.variable}`}
    >
      <body className="bg-[#040507] text-[#0b222c] antialiased">
        {children}
      </body>
    </html>
  );
}
