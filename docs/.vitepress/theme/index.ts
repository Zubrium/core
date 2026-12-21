import DefaultTheme from 'vitepress/theme'
import CoreDiagram from './CoreDiagram.vue'
import './style.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('CoreDiagram', CoreDiagram)
  }
}
