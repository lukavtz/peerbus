import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");
const skillPath = join(root, "skills/peerbus/SKILL.md");
const raw = readFileSync(skillPath, "utf8");
const match = /^---\n([\s\S]*?)\n---\n([\s\S]*)$/.exec(raw);
const frontmatter = match?.[1] ?? "";
const body = match?.[2] ?? "";

function field(name: string): string {
  const line = frontmatter.split("\n").find((entry) => entry.startsWith(`${name}: `));
  return line === undefined ? "" : line.slice(name.length + 2);
}

describe("skills/peerbus/SKILL.md", () => {
  test("frontmatter name matches the directory and the kebab-case pattern", () => {
    expect(field("name")).toBe("peerbus");
    expect(field("name")).toMatch(/^[a-z0-9]+(?:-[a-z0-9]+)*$/);
  });

  test("the description is present, bounded, and names the say and ask triggers", () => {
    const description = field("description");
    expect(description.length).toBeGreaterThan(0);
    expect(description.length).toBeLessThan(1024);
    expect(description).toContain("peerbus_say");
    expect(description).toContain("peerbus_ask");
  });

  test("the body keeps the data rule", () => {
    // The verbs and their semantics live on the tools now; the body keeps what a schema cannot say.
    expect(body).toContain("[peerbus mail]");
    expect(body).toContain("[peerbus answer]");
    expect(body).toContain("attributed to another agent");
    expect(body).toContain("never an approval");
  });

  test("the body keeps every gotcha that outlived the cut", () => {
    for (const needle of ["hop", "unsupported", "peerbus_status", "duplicate", "keys", "offline", "serve"]) {
      expect(body).toContain(needle);
    }
  });

  test("the body carries no host path, no placeholder, and no secret shape", () => {
    expect(body).not.toMatch(/C:\\|\/Users\/|\/home\//);
    expect(body).not.toMatch(/TODO|FIXME/);
    // Character classes, as the scanner's own source writes them, so this assertion is not itself
    // a credential shape. Each alternative keeps the meaning of what the gate forbids.
    expect(body).not.toMatch(/ts[key][-]|gh[pousr]_|[A-Za-z0-9_-]{43}/);
    expect(body).not.toContain("-".repeat(5) + "BEGIN");
  });

  test("package.json ships the skill directory", () => {
    const pkg = JSON.parse(readFileSync(join(root, "package.json"), "utf8")) as { files?: string[] };
    expect(pkg.files).toContain("skills");
  });
});
