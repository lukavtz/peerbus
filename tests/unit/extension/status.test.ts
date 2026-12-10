import { describe, expect, test } from "bun:test";
import { StatusLine, type StatusContext } from "../../../src/extension/status.ts";

function fake(mode: string): { ctx: StatusContext; calls: Array<[string, string | undefined]> } {
  const calls: Array<[string, string | undefined]> = [];
  return { ctx: { mode, ui: { setStatus: (key, text) => calls.push([key, text]) } }, calls };
}

describe("StatusLine", () => {
  test("writes the unread count in the tui", () => {
    const host = fake("tui");
    new StatusLine(host.ctx).set(3);
    expect(host.calls).toEqual([["peerbus", "✉ 3"]]);
  });

  test("shows offline in the tui", () => {
    const host = fake("tui");
    new StatusLine(host.ctx).offline();
    expect(host.calls).toEqual([["peerbus", "offline"]]);
  });

  test.each(["rpc", "print", "json"])("is a no-op in %s mode", (mode) => {
    const host = fake(mode);
    const line = new StatusLine(host.ctx);
    line.set(1);
    line.offline();
    expect(host.calls).toEqual([]);
  });
});
