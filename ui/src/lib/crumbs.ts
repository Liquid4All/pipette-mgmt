// A page's breadcrumbs: the pages above it, as the tree branches them. A step
// without a page of its own, such as **Me**, is drawn as plain words.

import { handle } from "./format";
import { orgName, type OrgRef } from "./orgs";
import { pathOf } from "./routes";

export interface Crumb {
  label: string;
  href?: string;
}

export const ME: readonly Crumb[] = [{ label: "Me" }];
export const SERVER: readonly Crumb[] = [{ label: "Server" }];
export const ORGS: Readonly<Crumb> = { label: "Organizations", href: pathOf({ page: "orgs" }) };
export const USERS: Readonly<Crumb> = { label: "Users", href: pathOf({ page: "users" }) };

/**
 * Use the organization record when available and the handle from the URL otherwise.
 * Link to the roster pages when `linked` is true.
 */
export function orgTrail(org: OrgRef | string, linked: boolean): readonly Crumb[] {
  const [label, reference] = typeof org === "string" ? [org, org] : [orgName(org), handle(org)];
  if (!linked) return [{ label: ORGS.label }, { label }];
  return [ORGS, { label, href: pathOf({ page: "org", org: reference }) }];
}
