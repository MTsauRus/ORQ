// 실제 로그 스키마(저장소 밖)가 있으면 '#schema/…' 를 그 파일로 바꾼다. 없으면 package.json imports 의 샘플(src/schema).
import { existsSync } from 'node:fs'
import path from 'node:path'
import type { Plugin } from 'vite'

export function schemaPlugin(dir: string): Plugin {
  return {
    name: 'oht-schema',
    enforce: 'pre',
    resolveId(source) {
      if (!source.startsWith('#schema/')) return null
      const file = path.join(dir, source.slice('#schema/'.length))
      return existsSync(file) ? file : null
    },
  }
}
