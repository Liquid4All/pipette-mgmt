import { describe, expect, test } from "vitest";
import type { SessionEndCause } from "../src/lib/api-types";
import { durationSecs, endCause, hasMachineKey, historyFilters, historyPairs, knownHostsLine, sessionEndLabel, sessionEnded, sessionRequest, sessionResultAvailable, sshCommand } from "../src/lib/sessions";

const READY = { address: "lab-1.tail1234.ts.net", port: 42022, login: "session", host_key: "ssh-ed25519 AAAAC3Nz" };

const key = (expires_at?: string | null) =>
  ({ added_at: "2026-11-30T00:00:00Z", key_details: "", key_id: "userkey_1", public_key: "00", expires_at });

describe("sessions", () => {
  test("a ready session gives the ssh command and the known_hosts line", () => {
    expect(sshCommand(READY)).toBe("ssh -p 42022 session@lab-1.tail1234.ts.net");
    expect(knownHostsLine(READY)).toBe("[lab-1.tail1234.ts.net]:42022 ssh-ed25519 AAAAC3Nz");
    expect(knownHostsLine({ ...READY, port: 22 })).toBe("lab-1.tail1234.ts.net ssh-ed25519 AAAAC3Nz");
  });

  test.each([
    { keys: [], has: false },
    { keys: [key("2026-12-07T00:00:00Z")], has: false },
    { keys: [key("2026-12-07T00:00:00Z"), key(null)], has: true },
    { keys: [key()], has: true },
  ])("an account with keys $keys has a machine key: $has", ({ keys, has }) => {
    expect(hasMachineKey({ keys })).toBe(has);
  });

  test.each([
    { hours: "", secs: undefined },
    { hours: "  ", secs: undefined },
    { hours: "2", secs: 7200 },
    { hours: "0.5", secs: 1800 },
    { hours: "0", secs: null },
    { hours: "-1", secs: null },
    { hours: "two", secs: null },
    { hours: "Infinity", secs: null },
    { hours: "5124095576030431", secs: null },
    { hours: "1e20", secs: null },
  ])("a duration of '$hours' hours is $secs seconds", ({ hours, secs }) => {
    expect(durationSecs(hours)).toBe(secs);
  });

  test("the request leaves out each blank field", () => {
    expect(sessionRequest("ev1_a", { hours: "", image: " ", sshKey: "" })).toEqual({ client_id: "ev1_a" });
    expect(sessionRequest("ev1_a", { hours: "1", image: " img:1 ", sshKey: " ssh-ed25519 AAAA me " })).toEqual({
      client_id: "ev1_a", max_duration: 3600, image: "img:1", ssh_public_key: "ssh-ed25519 AAAA me",
    });
  });

  test("the request builder rejects an out-of-range duration", () => {
    expect(sessionRequest("ev1_a", { hours: "1e20", image: "", sshKey: "" })).toBeNull();
  });

  test("a cancelling session keeps polling until cancellation finishes", () => {
    expect(sessionEnded({ state: "ended", plan_status: "cancelling" })).toBe(false);
    expect(sessionEnded({ state: "ended", plan_status: "cancelled" })).toBe(true);
    expect(sessionEnded({ state: "ended", plan_status: "complete" })).toBe(true);
  });

  test("an ended session still polls while the plan has no recorded cause and can be reconciled", () => {
    expect(sessionResultAvailable({ state: "ended", plan_status: "active", end_cause: null })).toBe(false);
    expect(sessionResultAvailable({ state: "ended", plan_status: "active", end_cause: "expired" })).toBe(true);
    expect(sessionResultAvailable({ state: "ended", plan_status: "complete", end_cause: null })).toBe(true);
    expect(sessionResultAvailable({ state: "ended", plan_status: "cancelling", end_cause: null })).toBe(false);
  });

  test.each<{ cause: SessionEndCause; label: string }>([
    { cause: "exited", label: "the session user exited" },
    { cause: "hard_limit", label: "the time limit passed" },
    { cause: "cancelled", label: "stopped" },
    { cause: "lease_lost", label: "the device lost its lease" },
    { cause: "failed", label: "the session failed" },
    { cause: "expired", label: "no device took the session in time" },
  ])("an ended session with cause $cause displays $label", ({ cause, label }) => {
    expect(endCause({ plan_status: "complete", end_cause: cause })).toBe(label);
  });

  test("a session with no end record uses only what its plan status says", () => {
    expect(endCause({ plan_status: "cancelled", end_cause: null })).toBe("stopped");
    expect(endCause({ plan_status: "complete", end_cause: null })).toBe("cause unavailable");
  });
});

describe("session history", () => {
  test("both filters and the page size survive paging, and applying filters drops the old cursor", () => {
    const current = new URLSearchParams("user_id=%20user_a%20&client_id=ev1_b&limit=1&cursor=old");
    const filters = historyFilters(current);
    expect(new URLSearchParams(historyPairs(filters, "next")).toString()).toBe(
      "user_id=user_a&client_id=ev1_b&limit=1&cursor=next");
    expect(new URLSearchParams(historyPairs({ ...filters, user_id: "user_b" })).toString()).toBe(
      "user_id=user_b&client_id=ev1_b&limit=1");
  });

  test("blank filters are omitted", () => {
    expect(historyPairs(historyFilters(new URLSearchParams("user_id=%20&client_id=ev1_b")))).toEqual(
      [["client_id", "ev1_b"]]);
  });

  test("a cancel and a lost lease each name their own cause", () => {
    expect(sessionEndLabel("cancelled")).toBe("stopped");
    expect(sessionEndLabel("lease_lost")).toBe("the device lost its lease");
  });
});
