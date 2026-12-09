import type { Metadata } from "next";
import { GeistSans } from "geist/font/sans";
import { GeistMono } from "geist/font/mono";
import "./globals.css";

export const metadata: Metadata = {
  title: "electric-ts — Zero-Dependency Postgres-to-Shape Sync Engine",
  description:
    "Pure TypeScript + Node 24 re-implementation of ElectricSQL v1. Stream PostgreSQL logical replication down to live clients with built-in node:sqlite and 699/699 upstream parity.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html
      lang="en"
      className={`${GeistSans.variable} ${GeistMono.variable}`}
    >
      <body className="bg-[#040507] text-[#0b222c] antialiased">
        {children}
      </body>
    </html>
  );
}
