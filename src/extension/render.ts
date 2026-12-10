import type { ExtensionAPI } from "@oh-my-pi/pi-coding-agent";
import { sanitizeForTerminal, type MailDetails } from "./deliver.ts";

const CARD_LINES = 8;

export function renderMailCard(details: MailDetails, content: string, width: number): string[] {
  const head = `✉ peerbus ${details.kind} from ${details.from} (${details.node}) id ${details.id}`;
  const body = sanitizeForTerminal(content).split("\n").slice(0, CARD_LINES);
  return [head, ...body].map((line) => line.slice(0, width));
}

export function registerMailRenderer(pi: ExtensionAPI): void {
  pi.registerMessageRenderer<MailDetails>("peerbus.mail", (message) => {
    const details = message.details;
    if (details === undefined) return undefined;
    const content = typeof message.content === "string" ? message.content : "";
    return { render: (width: number) => renderMailCard(details, content, width) };
  });
}
