// Node 도구(개발 서버 플러그인 · 발생기 브리지)가 실제 로그를 읽을 때 쓰는 이름 표. 파일이 없으면 샘플 이름 그대로다.
import { existsSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { setNames } from '../src/schema/names.ts'

export function loadNames(dir = process.env.OHT_SCHEMA_DIR || fileURLToPath(new URL('../../data/schema', import.meta.url))): void {
  const file = path.join(dir, 'names.json')
  if (existsSync(file)) setNames(JSON.parse(readFileSync(file, 'utf8')))
}
