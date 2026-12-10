import { describe, expect, test } from "bun:test";
import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import type { MailDetails } from "../../../src/extension/deliver.ts";
import { registerMailRenderer, renderMailCard } from "../../../src/extension/render.ts";

const details: MailDetails = { from: "luxvtz", node: "luxvtz.tail1234.ts.net", id: "mail-1", kind: "say", blobSha256: null };

function content(lines: number): string {
  return Array.from({ length: lines }, (_, index) => `line ${index + 1}`).join("\n");
}

describe("renderMailCard", () => {
  test("shows the header and at most eight lines of text", () => {
    const rows = renderMailCard(details, content(20), 80);
    expect(rows[0]).toBe("✉ peerbus say from luxvtz (luxvtz.tail1234.ts.net) id mail-1");
    expect(rows.slice(1)).toEqual(Array.from({ length: 8 }, (_, index) => `line ${index + 1}`));
  });

  test("a short body is shown whole", () => {
    expect(renderMailCard(details, "one\ntwo", 80)).toEqual([rows0(), "one", "two"]);
  });

  test("sanitizes the body and cuts every row to the width", () => {
    const rows = renderMailCard(details, "a\u001bb\u202Ec", 5);
    expect(rows[1]).toBe("a b c");
    expect(renderMailCard(details, "abcdefghij", 4)[1]).toBe("abcd");
    expect(renderMailCard(details, "abcdefghij", 4)[0]).toBe("✉ pe");
  });
});

function rows0(): string {
  return "✉ peerbus say from luxvtz (luxvtz.tail1234.ts.net) id mail-1";
}

describe("registerMailRenderer", () => {
  function fakePi(): { pi: ExtensionAPI; types: string[] } {
    const types: string[] = [];
    const pi = {
      registerMessageRenderer: (customType: string) => {
        types.push(customType);
      },
    } as unknown as ExtensionAPI;
    return { pi, types };
  }

  test("registers the peerbus.mail renderer", () => {
    const fake = fakePi();
    registerMailRenderer(fake.pi);
    expect(fake.types).toEqual(["peerbus.mail"]);
  });

  test("a message without details falls back to the default card", () => {
    const fake = fakePi();
    const renderers: Array<(message: { details?: unknown; content: unknown }) => unknown> = [];
    const pi = {
      registerMessageRenderer: (_type: string, renderer: (message: never) => unknown) => {
        renderers.push(renderer as (message: { details?: unknown; content: unknown }) => unknown);
      },
    } as unknown as ExtensionAPI;
    registerMailRenderer(pi);
    expect(renderers[0]!({ content: "x" })).toBeUndefined();
    const rows = renderers[0]!({ details, content: "one\ntwo" }) as { render(width: number): string[] };
    expect(rows.render(80)).toEqual([rows0(), "one", "two"]);
    void fake;
  });

  test("a non-string content renders as an empty body", () => {
    const renderers: Array<(message: { details?: unknown; content: unknown }) => unknown> = [];
    const pi = {
      registerMessageRenderer: (_type: string, renderer: (message: never) => unknown) => {
        renderers.push(renderer as (message: { details?: unknown; content: unknown }) => unknown);
      },
    } as unknown as ExtensionAPI;
    registerMailRenderer(pi);
    const rows = renderers[0]!({ details, content: [{ type: "text", text: "x" }] }) as { render(width: number): string[] };
    expect(rows.render(80)).toEqual([rows0(), ""]);
  });
});
