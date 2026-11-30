<script lang="ts">
  // The classic console's devices under an organization
  // (`static/templates/clients.html` under its branch): `GET /api/v1/clients?org_id=`,
  // the devices it owns, and its device pre-auth keys for a reader who may mint one.
  import DeviceKeys from "../lib/components/DeviceKeys.svelte";
  import DeviceListing from "../lib/components/DeviceListing.svelte";
  import OrgScope from "../lib/components/OrgScope.svelte";
  import { mayMintFor, orgDeviceReference } from "../lib/devices";
  import { here } from "../lib/route.svelte";
  import { pathOf, type RouteOf } from "../lib/routes";
  import { session } from "../lib/session.svelte";

  let { route }: { route: RouteOf<"org-devices"> } = $props();
  // Use the organization record from the session for readers without roster access.
  // `GET /api/v1/orgs/{org}` requires roster access.
  const reference = $derived(orgDeviceReference(route.org, session.account));
  const path = $derived(pathOf({ ...route, org: reference }));
  $effect(() => { here.under = reference === route.org ? null : path; });
</script>

<!-- Fresh, for "Registered clients", which a claim elsewhere in the app changes. -->
<OrgScope {reference} title="Devices" fresh={session.readsRoster}>
  {#snippet children(org)}
    <DeviceListing
      branch={{ kind: "org", ...org,
                count: "client_count" in org ? org.client_count ?? null : null }}
      {path} />
    {#if session.account && mayMintFor(session.account, org.org_id)}
      <DeviceKeys {org} />
    {/if}
  {/snippet}
</OrgScope>
