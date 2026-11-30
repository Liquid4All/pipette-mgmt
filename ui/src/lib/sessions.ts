// A session's request form, detail page, and history (`docs/api/sessions.md`).

import type { OpenSessionRequest, OwnUserView, SessionEndCause, SessionReadyReport, SessionView } from "./api-types";

/** How often the session page reads a session that has not ended, in milliseconds. */
export const POLL_MS = 5000;

export const sshCommand = (ready: SessionReadyReport) => `ssh -p ${ready.port} ${ready.login}@${ready.address}`;

export function knownHostsLine(ready: SessionReadyReport): string {
  const host = ready.port === 22 ? ready.address : `[${ready.address}]:${ready.port}`;
  return `${host} ${ready.host_key}`;
}

/**
 * Whether SSH can log in with a key of the account: a registered key with no
 * `expires_at`. A key with an expiry signs in one browser only.
 */
export const hasMachineKey = (account: Pick<OwnUserView, "keys">) => account.keys.some((key) => !key.expires_at);

export interface SessionForm {
  /** The duration in hours; blank asks for the server's maximum. */
  hours: string;
  /** The container image; blank uses the device's default. */
  image: string;
  /** An `ssh-ed25519` public key; blank sends none. */
  sshKey: string;
}

/** Whole seconds, `undefined` for a blank field, or `null` outside the API's positive u64 range. */
export function durationSecs(hours: string): number | undefined | null {
  if (!hours.trim()) return undefined;
  const secs = Math.round(Number(hours) * 3600);
  return secs > 0 && secs < 2 ** 64 ? secs : null;
}

/** Builds the request, omitting blank fields. Returns `null` for an invalid duration. */
export function sessionRequest(client_id: string, form: SessionForm): OpenSessionRequest | null {
  const secs = durationSecs(form.hours);
  if (secs === null) return null;
  const body: OpenSessionRequest = { client_id };
  if (secs !== undefined) body.max_duration = secs;
  if (form.image.trim()) body.image = form.image.trim();
  if (form.sshKey.trim()) body.ssh_public_key = form.sshKey.trim();
  return body;
}

/** The read route reports `ended` as soon as teardown starts. Poll until it finishes. */
export const sessionEnded = (view: Pick<SessionView, "state" | "plan_status">) =>
  view.state === "ended" && view.plan_status !== "cancelling";

/** The queue can report an ended session before maintenance records its cause. */
export const sessionResultAvailable = (view: Pick<SessionView, "state" | "plan_status" | "end_cause">) =>
  sessionEnded(view) && (view.end_cause != null || view.plan_status === "complete" || view.plan_status === "cancelled");

const END_CAUSES: Record<SessionEndCause, string> = {
  exited: "the session user exited",
  hard_limit: "the time limit passed",
  cancelled: "stopped",
  lease_lost: "the device lost its lease",
  failed: "the session failed",
  expired: "no device took the session in time",
};

export const sessionEndLabel = (cause: SessionEndCause): string => END_CAUSES[cause];

export function endCause(view: Pick<SessionView, "plan_status" | "end_cause">): string {
  if (view.end_cause != null) return sessionEndLabel(view.end_cause);
  return view.plan_status === "cancelled" ? sessionEndLabel("cancelled") : "cause unavailable";
}

interface HistoryFilters {
  user_id: string;
  client_id: string;
  /** Kept as typed so the API can validate it. */
  limit: string;
}

export const historyFilters = (query: URLSearchParams): HistoryFilters => ({
  user_id: query.get("user_id")?.trim() ?? "",
  client_id: query.get("client_id")?.trim() ?? "",
  limit: query.get("limit") ?? "",
});

/** The non-empty query pairs for a history request. A cursor, when given, selects a page. */
export function historyPairs(filters: HistoryFilters, cursor: string | null = null): [string, string][] {
  const pairs: [string, string][] = [
    ["user_id", filters.user_id],
    ["client_id", filters.client_id],
    ["limit", filters.limit],
    ["cursor", cursor ?? ""],
  ];
  return pairs.filter(([, value]) => value !== "");
}
