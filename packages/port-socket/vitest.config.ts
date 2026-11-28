import { defineConfig } from "vitest/config";

export default defineConfig({
  root: import.meta.dirname,
  test: {
    name: "port-socket",
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
});
