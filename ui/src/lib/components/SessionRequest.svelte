<script lang="ts">
  import { openSession } from "../api";
  import { navigateFrom, here } from "../route.svelte";
  import { pathOf } from "../routes";
  import { session } from "../session.svelte";
  import { hasMachineKey, sessionRequest } from "../sessions";
  import SettingRow from "./SettingRow.svelte";
  import SettingsSection from "./SettingsSection.svelte";
  import { Busy } from "./work.svelte";

  let { clientId }: { clientId: string } = $props();

  const work = new Busy();
  let hours = $state("");
  let image = $state("");
  let sshKey = $state("");
  const needsKey = $derived(!!session.account && !hasMachineKey(session.account));

  async function submit(event: SubmitEvent) {
    event.preventDefault();
    if (work.busy) return;
    const body = sessionRequest(clientId, { hours, image, sshKey: needsKey ? sshKey : "" });
    if (!body) {
      work.error = "Enter a valid duration in hours, within the supported range. Leave the field empty to use the server maximum.";
      return;
    }
    const from = here.path;
    await work.attempt(async () => {
      const filed = await openSession(session.signer, body);
      navigateFrom(from, pathOf({ page: "session", plan_id: filed.plan_id }));
    });
  }
</script>

<SettingsSection title="Session">
  <SettingRow title="Request a session"
              text="Log in to this device over SSH, in a container that only you use. The device finishes its current benchmark first. The session ends at its time limit or when you stop it.">
    {#snippet children(ids)}
      <form onsubmit={submit} aria-labelledby={ids.title} aria-describedby={ids.text}>
        <label><span>Duration in hours (blank for the server maximum)</span>
          <input type="text" inputmode="decimal" bind:value={hours} autocomplete="off" placeholder="2">
        </label>
        <label><span>Container image (blank for the device default)</span>
          <input type="text" bind:value={image} autocomplete="off" spellcheck="false"
                 placeholder="nvidia/cuda:12.6.3-runtime-ubuntu24.04">
        </label>
        {#if needsKey}
          <label><span>SSH public key (your account has no key that SSH can use)</span>
            <input type="text" bind:value={sshKey} autocomplete="off" spellcheck="false" required
                   placeholder="ssh-ed25519 AAAA… me@laptop">
          </label>
        {/if}
        {#if work.error}<p class="err" role="alert">{work.error}</p>{/if}
        <button type="submit" class="primary" aria-disabled={work.busy}>
          {work.busy ? "Requesting…" : "Request a session"}</button>
      </form>
    {/snippet}
  </SettingRow>
</SettingsSection>
