<script lang="ts">
  import { sessionHistory } from "../lib/api";
  import type { SessionHistoryRowPage } from "../lib/api-types";
  import Loaded from "../lib/components/Loaded.svelte";
  import PageHead from "../lib/components/PageHead.svelte";
  import Pager from "../lib/components/Pager.svelte";
  import { Loader } from "../lib/components/work.svelte";
  import { SERVER } from "../lib/crumbs";
  import { duration, when } from "../lib/format";
  import { here, navigate } from "../lib/route.svelte";
  import { clientLink, href, pathOf, type RouteOf } from "../lib/routes";
  import { session } from "../lib/session.svelte";
  import { historyFilters, historyPairs, sessionEndLabel } from "../lib/sessions";

  let { route }: { route: RouteOf<"session-history"> } = $props();

  const path = $derived(pathOf(route));
  const filters = $derived(historyFilters(here.query));
  const cursor = $derived(here.query.get("cursor"));
  const asked = $derived(new URLSearchParams(historyPairs(filters, cursor)).toString());
  const page = new Loader<SessionHistoryRowPage>();
  $effect(() => {
    const query = asked;
    void page.run(() => sessionHistory(session.signer, query));
  });

  let userId = $state("");
  let clientId = $state("");
  $effect.pre(() => {
    userId = filters.user_id;
    clientId = filters.client_id;
  });

  function apply(event: SubmitEvent) {
    event.preventDefault();
    userId = userId.trim();
    clientId = clientId.trim();
    const next = href(path, historyPairs({ ...filters, user_id: userId, client_id: clientId }));
    if (next !== href(here.path, [...here.query])) navigate(next);
    else void page.run(() => sessionHistory(session.signer, asked));
  }
</script>

<PageHead trail={SERVER} title="Session history" />
<form class="bar" onsubmit={apply} aria-label="Filter sessions">
  <label><span>User ID</span>
    <input bind:value={userId} autocomplete="off" spellcheck="false" />
  </label>
  <label><span>Device ID</span>
    <input bind:value={clientId} autocomplete="off" spellcheck="false" />
  </label>
  <button type="submit">Apply</button>
</form>

<Loaded of={page}>
  {#snippet children(view)}
    {#if view.unreadable}<p class="muted">{view.unreadable} session(s) did not read.</p>{/if}
    {#if view.items.length}
      <div class="wide">
        <table>
          <thead><tr>
            <th scope="col">Session</th>
            <th scope="col">User</th>
            <th scope="col">Device</th>
            <th scope="col">Requested</th>
            <th scope="col">Started</th>
            <th scope="col">Duration</th>
            <th scope="col">End cause</th>
          </tr></thead>
          <tbody>
            {#each view.items as row (row.plan_id)}
              <tr>
                <td><a class="id" href={pathOf({ page: "session", plan_id: row.plan_id })}>{row.plan_id}</a></td>
                <td class="id">{row.user_id}</td>
                <td><a class="id" href={clientLink(row.client_id)}>{row.client_id}</a></td>
                <td>{when(row.requested_at)}</td>
                <td>{when(row.started_at)}</td>
                <td>{duration(row.duration_secs == null ? null : row.duration_secs * 1000)}</td>
                <td>{#if row.end_cause == null}<span class="muted">not ended</span>{:else}{sessionEndLabel(row.end_cause)}{/if}</td>
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
    {:else}
      <p class="muted">No {cursor ? "older " : ""}sessions{filters.user_id || filters.client_id ? " match these filters" : ""}.</p>
    {/if}
    <Pager {cursor} first={href(path, historyPairs(filters))}
           next={view.next_cursor ? href(path, historyPairs(filters, view.next_cursor)) : null} />
  {/snippet}
</Loaded>
