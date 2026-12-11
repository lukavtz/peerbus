import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const EXTENSION_ENTRY = "./src/extension/index.ts";

interface PluginFeature {
  description?: string;
  default?: boolean;
  extensions?: string[];
}

interface PluginManifest {
  description?: string;
  extensions?: string[];
  features?: Record<string, PluginFeature>;
}

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");
const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8")) as { omp?: PluginManifest };
const manifest = pkg.omp;
const carriers = Object.values(manifest?.features ?? {}).filter(feature =>
  Array.isArray(feature.extensions) ? feature.extensions.includes(EXTENSION_ENTRY) : false,
);

describe("package.json omp manifest", () => {
  test("the manifest block exists", () => {
    expect(manifest).toBeDefined();
  });

  test("the base extensions array does not load the extension", () => {
    // A base entry always loads: the plugin would register tools in every session.
    expect(Array.isArray(manifest?.extensions) ? manifest.extensions : []).not.toContain(EXTENSION_ENTRY);
  });

  test("at least one feature loads the extension", () => {
    expect(carriers.length).toBeGreaterThan(0);
  });

  test("every feature that loads the extension is off by default", () => {
    for (const feature of carriers) {
      expect(feature.default).toBe(false);
    }
  });
});
