// DSH-506 외부 리소스 미사용 검사 — 빌드 결과물(dist/)이 인터넷의 파일을 부르지 않는지 본다. 실행: npm run build && npm run test:offline
// 사내망(인터넷 차단)에서는 외부 CDN 글꼴 · 스크립트 · 지도 · 이미지를 받을 수 없다. 화면이 쓰는 파일은 모두 빌드에 들어 있어야 한다.
//
// 보는 것
//   HTML: src · href · srcset · poster · action · data 속성이 http(s):// 또는 //(프로토콜 생략)로 시작하면 실패.
//   CSS : url(...) · @import 가 외부 주소면 실패(data: 와 같은 출처 경로는 통과).
//   JS  : 문자열 안의 http(s):// 주소는 아래 ALLOWED(요청하지 않는 글자 — XML 네임스페이스 · 오류 안내 링크 · 주석)만 통과.
//         새 외부 주소가 생기면 실패한다. 실제로 요청하지 않는 글자라면 이유와 함께 ALLOWED에 더한다.
// 한계: JS에서 주소를 조각내 이어 붙이거나 '//호스트' 형태로 부르는 경우는 못 잡는다 → 인터넷을 막은 브라우저 실측(result.md)으로 보완.
import assert from 'node:assert/strict'
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { extname, join, relative, resolve } from 'node:path'

/** 요청하지 않는 외부 주소(앞부분 일치). 이유를 함께 적는다. */
export const ALLOWED: { prefix: string; why: string }[] = [
  { prefix: 'http://www.w3.org/', why: 'SVG · MathML · XLink · XML 네임스페이스 식별자(React DOM, 인라인 SVG). 요청하지 않음' },
  { prefix: 'https://react.dev/errors/', why: 'React 운영 빌드 오류 메시지에 들어가는 안내 링크 글자. 요청하지 않음' },
  { prefix: 'https://jcgt.org/published/', why: 'three.js 소스 주석에 남은 논문 출처. 요청하지 않음' },
]

export interface Finding {
  file: string
  kind: 'html' | 'css' | 'js'
  url: string
}

const EXTERNAL = /^(?:https?:)?\/\//i

export function isExternal(value: string): boolean {
  return EXTERNAL.test(value.trim())
}

export function isAllowed(url: string): boolean {
  return ALLOWED.some((a) => url.startsWith(a.prefix))
}

/** HTML 속성에서 외부 주소를 찾는다 */
export function scanHtml(text: string): string[] {
  const out: string[] = []
  // xlink:href · imagesrcset(<link rel=preload>)도 이 목록에 걸린다
  const attr = /(?:^|[\s<:])(?:src|href|srcset|imagesrcset|poster|action|data)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))/gi
  for (const m of text.matchAll(attr)) {
    const value = m[1] ?? m[2] ?? m[3] ?? ''
    // srcset은 쉼표로 여러 후보
    for (const part of value.split(',')) {
      const url = part.trim().split(/\s+/)[0] ?? ''
      if (isExternal(url)) out.push(url)
    }
  }
  // <meta http-equiv="refresh" content="0;url=https://…">
  for (const m of text.matchAll(/\bcontent\s*=\s*(?:"([^"]*)"|'([^']*)')/gi)) {
    const url = /url\s*=\s*(\S+)/i.exec(m[1] ?? m[2] ?? '')?.[1]
    if (url && isExternal(url)) out.push(url)
  }
  // 인라인 style="…" 안의 CSS
  for (const m of text.matchAll(/\bstyle\s*=\s*(?:"([^"]*)"|'([^']*)')/gi)) out.push(...scanCss(m[1] ?? m[2] ?? ''))
  return out
}

/** HTML 안의 <script> 본문(인라인 스크립트) */
export function inlineScripts(text: string): string[] {
  return [...text.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].map((m) => m[1] ?? '').filter((s) => s.trim() !== '')
}

/** CSS url(...) · @import 에서 외부 주소를 찾는다 */
export function scanCss(text: string): string[] {
  const out: string[] = []
  for (const m of text.matchAll(/url\(\s*(?:"([^"]*)"|'([^']*)'|([^)]*))\s*\)/gi)) {
    const url = (m[1] ?? m[2] ?? m[3] ?? '').trim()
    if (url.startsWith('data:')) continue
    if (isExternal(url)) out.push(url)
  }
  for (const m of text.matchAll(/@import\s+(?:"([^"]*)"|'([^']*)')/gi)) {
    const url = (m[1] ?? m[2] ?? '').trim()
    if (isExternal(url)) out.push(url)
  }
  return out
}

/** JS 안의 http(s):// 주소 중 ALLOWED가 아닌 것 */
export function scanJs(text: string): string[] {
  const out: string[] = []
  // JSON · 압축 코드의 이스케이프된 슬래시(https:\/\/…)도 주소로 본다
  for (const m of text.replace(/\\\//g, '/').matchAll(/https?:\/\/[^\s"'`)\\<>]+/gi)) {
    if (!isAllowed(m[0])) out.push(m[0])
  }
  return out
}

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name)
    return statSync(path).isDirectory() ? walk(path) : [path]
  })
}

export function scanDist(dist: string): { files: number; findings: Finding[] } {
  const findings: Finding[] = []
  let files = 0
  for (const path of walk(dist)) {
    const ext = extname(path).toLowerCase()
    const file = relative(dist, path)
    if (ext === '.html') {
      files++
      const text = readFileSync(path, 'utf8')
      for (const url of scanHtml(text)) findings.push({ file, kind: 'html', url })
      // <style> 안 CSS도 본다
      for (const m of text.matchAll(/<style[^>]*>([\s\S]*?)<\/style>/gi)) {
        for (const url of scanCss(m[1] ?? '')) findings.push({ file, kind: 'css', url })
      }
      for (const script of inlineScripts(text)) {
        for (const url of scanJs(script)) findings.push({ file, kind: 'js', url })
      }
    } else if (ext === '.css') {
      files++
      for (const url of scanCss(readFileSync(path, 'utf8'))) findings.push({ file, kind: 'css', url })
    } else if (['.js', '.mjs', '.json', '.webmanifest', '.gltf'].includes(ext)) {
      // .json · .webmanifest · .gltf(three 모델의 "uri")도 문자열 주소로 본다
      files++
      for (const url of scanJs(readFileSync(path, 'utf8'))) findings.push({ file, kind: 'js', url })
    } else if (ext === '.svg') {
      // SVG 안의 <image href> · <use href> · CSS
      files++
      const text = readFileSync(path, 'utf8')
      for (const url of scanHtml(text)) if (!isAllowed(url)) findings.push({ file, kind: 'html', url })
      for (const url of scanCss(text)) findings.push({ file, kind: 'css', url })
    }
  }
  return { files, findings }
}

/** 검사기 자체 확인 뒤 빌드 결과물 검사. 다른 스크립트가 import만 할 때는 돌지 않는다. */
function main() {
  // ---- 검사기 자체 확인(지어낸 입력) ----
  let passed = 0
  function check(name: string, fn: () => void) {
    fn()
    passed++
    console.log(`ok - ${name}`)
  }

  check('HTML: 외부 스크립트 · 글꼴 링크 · 프로토콜 생략 주소를 찾는다', () => {
    const html = `<link rel="stylesheet" href="https://fonts.example.test/css?family=X">
      <script src="//cdn.example.test/lib.js"></script><img src='http://img.example.test/a.png'>`
    assert.deepEqual(scanHtml(html), ['https://fonts.example.test/css?family=X', '//cdn.example.test/lib.js', 'http://img.example.test/a.png'])
  })

  check('HTML: 같은 출처 경로 · data: · 앵커는 통과', () => {
    const html = `<link rel="icon" href="/favicon.svg"><script type="module" src="/assets/index-abc.js"></script>
      <a href="#top">위</a><img src="data:image/png;base64,AAAA">`
    assert.deepEqual(scanHtml(html), [])
  })

  check('HTML: srcset 후보 중 외부 주소만', () => {
    assert.deepEqual(scanHtml(`<img srcset="/a.png 1x, https://x.example.test/b.png 2x">`), ['https://x.example.test/b.png'])
  })

  check('CSS: 외부 url() · @import 를 찾고 data: · 상대 경로는 통과', () => {
    const css = `@import 'https://fonts.example.test/x.css';
      @font-face { src: url(https://fonts.example.test/a.woff2) format('woff2'); }
      .a { background: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg'%3E%3C/svg%3E"); }
      .b { background: url(/assets/logo-abc.svg); } .c { background: url('../img/x.png'); }`
    assert.deepEqual(scanCss(css).sort(), ['https://fonts.example.test/a.woff2', 'https://fonts.example.test/x.css'])
  })

  check('JS: 허용 목록(네임스페이스 · 오류 안내 · 주석)은 통과, 새 외부 주소는 실패', () => {
    const js = `const ns="http://www.w3.org/2000/svg";throw Error("https://react.dev/errors/"+e);
      // https://jcgt.org/published/0007/04/01/
      fetch("https://tiles.example.test/{z}/{x}/{y}.png")`
    assert.deepEqual(scanJs(js), ['https://tiles.example.test/{z}/{x}/{y}.png'])
  })

  check('JS: 템플릿 문자열 끝 · 괄호에서 주소를 끊는다', () => {
    assert.deepEqual(scanJs('a(`https://cdn.example.test/x.js`)'), ['https://cdn.example.test/x.js'])
  })

  check('HTML: 인라인 <script> · meta refresh · style 속성 · imagesrcset · xlink:href', () => {
    const html = `<script>fetch('https://beacon.example.test/x')</script><script type="module" src="/assets/a.js"></script>
      <meta http-equiv="refresh" content="0;url=https://go.example.test/">
      <div style="background:url(https://img.example.test/bg.png)"></div>
      <link rel="preload" as="image" imagesrcset="https://img.example.test/a.png 1x">
      <svg><use xlink:href="https://icons.example.test/s.svg#a"/></svg>`
    assert.deepEqual(scanHtml(html).sort(), [
      'https://go.example.test/', 'https://icons.example.test/s.svg#a', 'https://img.example.test/a.png', 'https://img.example.test/bg.png',
    ])
    assert.deepEqual(inlineScripts(html).flatMap(scanJs), ['https://beacon.example.test/x'])
  })

  check('JS · JSON: 이스케이프된 슬래시 주소도 찾는다', () => {
    assert.deepEqual(scanJs('{"uri":"https:\\/\\/models.example.test\\/oht.glb"}'), ['https://models.example.test/oht.glb'])
  })

  console.log(`# 검사기 확인 ${passed}개 통과`)

  // ---- 실제 빌드 결과물 검사 ----
  const dist = resolve(process.argv[2] ?? join(import.meta.dirname, '..', 'dist'))
  if (!existsSync(join(dist, 'index.html'))) {
    console.error(`not ok - ${dist}/index.html 없음 — 먼저 npm run build`)
    process.exit(1)
  }
  const { files, findings } = scanDist(dist)
  if (findings.length > 0) {
    console.error(`not ok - 빌드 결과물에 외부 주소 ${findings.length}건(사내망에서 못 받음):`)
    for (const f of findings) console.error(`  ${f.kind}  ${f.file}  ${f.url}`)
    console.error('  실제로 요청하지 않는 글자라면 scripts/check-offline.ts ALLOWED에 이유와 함께 더한다.')
    process.exit(1)
  }
  console.log(`ok - 빌드 결과물 ${files}개 파일(html · css · js · json · svg)에 외부 주소 없음 (${relative(process.cwd(), dist) || '.'})`)
}

if (import.meta.main) main()
