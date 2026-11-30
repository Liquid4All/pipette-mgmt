import { describe, expect, test } from "vitest";
import { orgTrail } from "../src/lib/crumbs";

describe("an organization's crumbs", () => {
  test("link the organizations, then its overview by handle", () => {
    expect(orgTrail({ slug: "acme", org_id: "org_acme" }, true))
      .toEqual([{ label: "Organizations", href: "/app/orgs" }, { label: "acme", href: "/app/orgs/acme" }]);
    // The reserved slug is addressed by id, as the tree links it.
    expect(orgTrail({ slug: "new", org_id: "org_new" }, true)[1]).toEqual({ label: "new", href: "/app/orgs/org_new" });
  });

  test("print the display name and link by handle", () => {
    expect(orgTrail({ slug: "acme", org_id: "org_acme", display_name: "Acme Corp." }, true)[1])
      .toEqual({ label: "Acme Corp.", href: "/app/orgs/acme" });
  });

  test("draw plain words for a reader of no roster, whose roster pages refuse it", () => {
    expect(orgTrail({ slug: "acme", org_id: "org_acme" }, false))
      .toEqual([{ label: "Organizations" }, { label: "acme" }]);
  });

  test("name the address's handle before it resolves", () => {
    expect(orgTrail("org_acme", true)[1]).toEqual({ label: "org_acme", href: "/app/orgs/org_acme" });
  });
});
