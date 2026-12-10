export interface StatusContext {
  mode: string;
  ui: { setStatus(key: string, text: string | undefined): void };
}

/** The status line exists only in the TUI; every other mode has nowhere to draw it. */
export class StatusLine {
  readonly #ctx: StatusContext;

  constructor(ctx: StatusContext) {
    this.#ctx = ctx;
  }

  set(unread: number): void {
    this.#write(`✉ ${unread}`);
  }

  offline(): void {
    this.#write("offline");
  }

  #write(text: string): void {
    if (this.#ctx.mode === "tui") this.#ctx.ui.setStatus("peerbus", text);
  }
}
