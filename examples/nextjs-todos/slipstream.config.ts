import { defineConfig } from "slipstream-ts/server";
import { verifyListToken } from "./src/lib/list-auth.ts";

export default defineConfig({
  cors: { origins: ["https://slipstream-ts-demo.vercel.app"] },
  authenticate: (req) => {
    const auth = req.headers.get("authorization") ?? "";
    const token = auth.startsWith("Bearer ") ? auth.slice(7).trim() : null;
    const verified = verifyListToken(token);
    return verified ? { listId: verified.listId } : null;
  },
  tables: {
    todos: {
      columns: [
        "id",
        "list_id",
        "title",
        "completed",
        "priority",
        "tag",
        "created_at",
      ],
      where: (user) => ({ list_id: user.listId }),
    },
  },
  dashboard: {
    enabled: Boolean(process.env.DASHBOARD_PASSWORD),
    password: process.env.DASHBOARD_PASSWORD,
  },
});
