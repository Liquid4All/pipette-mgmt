<script lang="ts">
  import { cancelSession, sessionView } from "../lib/api";
  import Command from "../lib/components/Command.svelte";
  import ConfirmDialog from "../lib/components/ConfirmDialog.svelte";
  import { describe } from "../lib/components/guard";
  import Loaded from "../lib/components/Loaded.svelte";
  import PageHead from "../lib/components/PageHead.svelte";
  import { Loader } from "../lib/components/work.svelte";
  import { ME } from "../lib/crumbs";
  import { duration } from "../lib/format";
  import { clientLink, type RouteOf } from "../lib/routes";
  import { session } from "../lib/session.svelte";
  import { POLL_MS, endCause, knownHostsLine, sessionEnded, sessionResultAvailable, sshCommand } from "../lib/sessions";
  import type { SessionView } from "../lib/api-types";

  let { route }: { route: RouteOf<"session"> } = $props();

  const id = $derived(route.plan_id);
  const view = new Loader<SessionView>();
  /** When the last answer came, and the clock the countdown runs from. */
  let readAt = $state(Date.now());
  let now = $state(Date.now());
  /** The stop this page asked for. A cancel takes effect on the next queue pass, so the session can still read as ready. */
  let stopAsked = $state(false);
  let confirm = $state<ReturnType<typeof ConfirmDialog>>();

  let pendingRead: Promise<void> | undefined;
  function read(keep: boolean) {
    pendingRead = view.run(async () => {
      const answer = await sessionView(session.signer, id);
      readAt = now = Date.now();
      return answer;
    }, keep).finally(() => { pendingRead = undefined; });
    return pendingRead;
  }
  void read(false);

  const ended = $derived(view.data !== null && sessionEnded(view.data));
  const resultAvailable = $derived(view.data !== null && sessionResultAvailable(view.data));
  const refused = $derived(view.status !== null && view.status >= 400 && view.status < 500
    && view.status !== 408 && view.status !== 429);
  $effect(() => {
    if (resultAvailable || refused) return;
    const timer = setInterval(() => {
      if (!pendingRead) void read(true);
    }, POLL_MS);
    return () => clearInterval(timer);
  });

  const counting = $derived(!ended && view.data?.remaining_secs != null);
  $effect(() => {
    if (!counting) return;
    const timer = setInterval(() => { now = Date.now(); }, 1000);
    return () => clearInterval(timer);
  });
  const remainingMs = $derived(view.data?.remaining_secs == null
    ? null : Math.max(0, view.data.remaining_secs * 1000 - (now - readAt)));

  function stop() {
    void confirm?.ask({
      title: "Stop this session?",
      text: "The server ends the session at its next queue pass. Work that is only in the session container is lost.",
      action: "Stop the session",
      pending: "Stopping…",
      run: async () => {
        try {
          await cancelSession(session.signer, id);
        } catch (e) {
          return describe(e);
        }
        stopAsked = true;
        await pendingRead;
        await read(true);
        return null;
      },
    });
  }
</script>

<PageHead trail={ME} title="Session" />
<ConfirmDialog bind:this={confirm} />

<Loaded of={view}>
  {#snippet children(s)}
    <dl>
      <dt>plan_id</dt><dd class="id">{s.plan_id}</dd>
      <dt>device</dt><dd><a class="id" href={clientLink(s.client_id)}>{s.client_id}</a></dd>
      <dt>state</dt><dd role="status">
        {#if s.plan_status === "cancelling"}Stopping the session…
        {:else if resultAvailable}Ended: {endCause(s)}
        {:else if ended}Session ended. Waiting for the server to record why…
        {:else if stopAsked}Stop requested. The session ends at the next queue pass.
        {:else if s.state === "ready"}Ready
        {:else if s.remaining_secs === null}Waiting for the device to take the session
        {:else}Waiting for the device to start the session{/if}
      </dd>
      <dt>max_duration</dt><dd>{duration(s.max_duration * 1000)}</dd>
      {#if s.state !== "ended"}<dt>time remaining</dt><dd>{duration(remainingMs)}</dd>{/if}
    </dl>

    {#if s.state === "ready" && s.ready}
      <section aria-labelledby="session-login">
        <h2 id="session-login">Log in</h2>
        <p>Run this command:</p>
        <Command command={sshCommand(s.ready)} copyLabel="Copy the ssh command" />
        <p>To check the host key, add this line to <code>~/.ssh/known_hosts</code> before you log in:</p>
        <Command command={knownHostsLine(s.ready)} copyLabel="Copy the known_hosts line" />
      </section>
    {/if}

    {#if s.may_cancel && s.state !== "ended"}
      <div class="bar">
        <button type="button" class="danger" aria-disabled={stopAsked} onclick={() => { if (!stopAsked) stop(); }}>
          Stop the session</button>
      </div>
    {/if}
  {/snippet}
</Loaded>
