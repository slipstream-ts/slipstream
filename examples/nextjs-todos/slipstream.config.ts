import { defineConfig } from "slipstream-ts/server";

export default defineConfig({
  cors: { origins: ["https://slipstream-ts-demo.vercel.app"] },
  tables: {
    todos: {
      public: true,
      columns: ["id", "title", "completed", "priority", "tag", "created_at"],
    },
  },
  dashboard: {
    enabled: Boolean(process.env.DASHBOARD_PASSWORD),
    password: process.env.DASHBOARD_PASSWORD,
  },
});
