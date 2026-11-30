<script lang="ts" generics="N extends string">
  let { boxes, toggle }: {
    boxes: { name: N; checked: boolean; offered: boolean; note: string | null; description?: string }[];
    toggle: (name: N, on: boolean) => void;
  } = $props();

  const uid = $props.id();
</script>

<table class="fit">
  <tbody>
    {#each boxes as box (box.name)}
      <tr>
        <td><input type="checkbox" id="{uid}-{box.name}" disabled={!box.offered} checked={box.checked}
                   onchange={(event) => toggle(box.name, event.currentTarget.checked)}></td>
        <td><label for="{uid}-{box.name}"><code>{box.name}</code></label></td>
        {#if box.description !== undefined}<td>{box.description}</td>{/if}
        <td class="muted">{box.note ?? ""}</td>
      </tr>
    {/each}
  </tbody>
</table>
