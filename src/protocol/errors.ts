export const PEERBUS_CODES = [
  "bad_frame",
  "bad_mac",
  "bad_envelope",
  "unknown_peer",
  "peer_identity_mismatch",
  "rate_limited",
  "spool_full",
  "blob_unauthorized",
  "blob_too_large",
  "blob_corrupt",
  "blob_quota",
  "no_session",
  "consent_denied",
  "consent_timeout",
  "unsupported",
  "timeout",
  "internal",
] as const;

export type PeerBusCode = (typeof PEERBUS_CODES)[number];

/** `detail` is a static diagnostic: never a secret, a MAC, a key or envelope text. */
export class PeerBusError extends Error {
  override readonly name = "PeerBusError";
  readonly code: PeerBusCode;
  readonly detail?: string;

  constructor(code: PeerBusCode, detail?: string) {
    super(detail ?? code);
    this.code = code;
    if (detail !== undefined) this.detail = detail;
  }
}
