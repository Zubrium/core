import { defineConfig } from 'vitepress'
import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

const navigation = JSON.parse(readFileSync(new URL('./navigation.generated.json', import.meta.url), 'utf8'))
const { ref, stable, sections } = navigation
const site = fileURLToPath(new URL('./site', import.meta.url))
const group = (text: string, items: { text: string; link: string }[]) => ({ text, items })
const sidebar = [
  group('Руководство', sections.guide),
  group('Спецификации', sections.spec),
  group('Эксплуатация', sections.operations),
  group('Go API', sections.api),
  ...(sections.examples.length ? [group('Примеры', sections.examples)] : [])
]

export default defineConfig({
  title: 'Zubrium Core',
  description: 'Документация Go-библиотеки Zubrium Core',
  lang: 'ru-RU',
  locales: { root: { label: 'Русский', lang: 'ru-RU' } },
  base: process.env.DOCS_BASE || '/core/',
  srcDir: site,
  outDir: process.env.DOCS_OUT_DIR || '.vitepress/dist',
  lastUpdated: false,
  cleanUrls: true,
  themeConfig: {
    search: { provider: 'local' },
    nav: [
      { text: 'Руководство', link: '/guide/getting-started' },
      { text: ref === 'main' ? 'Версия · main' : 'Версия · ' + ref, items: [
        { text: 'Актуальная · main', link: 'https://zubrium.github.io/core/' },
        { text: 'Стабильная · ' + stable, link: 'https://zubrium.github.io/core/' + stable + '/' }
      ] },
      { text: 'GitHub', link: 'https://github.com/Zubrium/core' }
    ],
    sidebar,
    outline: { label: 'На этой странице' },
    docFooter: { prev: 'Назад', next: 'Далее' },
    lastUpdatedText: 'Обновлено',
    returnToTopLabel: 'Наверх',
    sidebarMenuLabel: 'Меню',
    darkModeSwitchLabel: 'Тема',
    lightModeSwitchTitle: 'Светлая тема',
    darkModeSwitchTitle: 'Тёмная тема'
  },
  markdown: {
    config(md) {
      const render = md.renderer.rules.fence!
      md.renderer.rules.fence = (tokens, index, options, env, self) => {
        if (tokens[index].info.trim() !== 'mermaid') return render(tokens, index, options, env, self)
        const encoded = Buffer.from(tokens[index].content, 'utf8').toString('base64')
        return '<CoreDiagram encoded="' + encoded + '" />\n'
      }
    }
  }
})
