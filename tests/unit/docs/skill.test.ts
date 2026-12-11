import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "../../..");
const skillPath = join(root, "skills/peerbus/SKILL.md");

/** git checks the file out with CRLF on Windows, so the parser may not assume LF. */
function parseSkill(text: string): { frontmatter: string; body: string } {
  const match = /^---\n([\s\S]*?)\n---\n([\s\S]*)$/.exec(text.replace(/\r\n?/g, "\n"));
  return { frontmatter: match?.[1] ?? "", body: match?.[2] ?? "" };
}

function field(frontmatter: string, name: string): string {
  const line = frontmatter.split("\n").find((entry) => entry.startsWith(`${name}: `));
  return line === undefined ? "" : line.slice(name.length + 2);
}

const { frontmatter, body } = parseSkill(readFileSync(skillPath, "utf8"));

describe("skills/peerbus/SKILL.md", () => {
  test("frontmatter name matches the directory and the kebab-case pattern", () => {
    expect(field(frontmatter, "name")).toBe("peerbus");
    expect(field(frontmatter, "name")).toMatch(/^[a-z0-9]+(?:-[a-z0-9]+)*$/);
  });

  test("the description is present, bounded, and names the say and ask triggers", () => {
    const description = field(frontmatter, "description");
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

  test("a CRLF checkout of the skill still parses", () => {
    // windows-latest runs with core.autocrlf=true, so git writes CRLF at checkout.
    const dir = mkdtempSync(join(tmpdir(), "peerbus-skill-"));
    try {
      const crlf = join(dir, "SKILL.md");
      writeFileSync(crlf, readFileSync(skillPath, "utf8").replace(/\n/g, "\r\n"));
      const parsed = parseSkill(readFileSync(crlf, "utf8"));
      expect(field(parsed.frontmatter, "name")).toBe("peerbus");
      expect(parsed.body).toContain("[peerbus mail]");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
