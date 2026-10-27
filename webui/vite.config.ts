import { defineConfig } from "vite";
import preact from "@preact/preset-vite";
export default defineConfig({
  plugins: [preact()], base: "/",
  resolve: { alias: { src: new URL("./src/vmui", import.meta.url).pathname } },
  build: { outDir: "dist", emptyOutDir: true },
  server: { proxy: { "/api": "http://127.0.0.1:9090" } },
});
