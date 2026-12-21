<script setup lang="ts">
import { onMounted, onBeforeUnmount, ref } from 'vue'

const props = defineProps<{ encoded: string }>()
const svg = ref('')
const error = ref('')
let observer: MutationObserver | undefined
let disposed = false
let generation = 0

async function render() {
  const current = ++generation
  try {
    const { default: mermaid } = await import('mermaid')
    const bytes = Uint8Array.from(atob(props.encoded), c => c.charCodeAt(0))
    const source = new TextDecoder().decode(bytes)
    mermaid.initialize({
      startOnLoad: false,
      securityLevel: 'strict',
      theme: document.documentElement.classList.contains('dark') ? 'dark' : 'default'
    })
    const id = 'core-diagram-' + crypto.randomUUID()
    const result = await mermaid.render(id, source)
    if (!disposed && current === generation) {
      svg.value = result.svg
      error.value = ''
    }
  } catch (e) {
    if (!disposed && current === generation) error.value = String(e)
  }
}

onMounted(() => {
  void render()
  observer = new MutationObserver(() => void render())
  observer.observe(document.documentElement, { attributes: true, attributeFilter: ['class'] })
})
onBeforeUnmount(() => {
  disposed = true
  observer?.disconnect()
})
</script>

<template>
  <div class="core-diagram" role="img" aria-label="Архитектурная диаграмма">
    <div v-if="svg" v-html="svg" />
    <p v-else-if="error">Не удалось отобразить диаграмму. {{ error }}</p>
    <p v-else>Загрузка диаграммы…</p>
  </div>
</template>
