// 개발 서버 측정용 기록(DSH-514 3.5단계): 차량 그리기 · 위치 계산 시간, 타임라인 이동 → 화면 갱신 지연.
// window.__mapPerf에 쌓이고 브라우저 자동화 도구가 읽는다. 운영 빌드에서는 import.meta.env.DEV가 false라 아무 일도 하지 않는다.

interface Probe {
  samples: Record<string, number[]>
  marks: Record<string, number>
}

const MAX_SAMPLES = 5000

const probe: Probe | null = import.meta.env.DEV
  ? (((globalThis as { __mapPerf?: Probe }).__mapPerf ??= { samples: {}, marks: {} }) as Probe)
  : null

export function perfSample(name: string, ms: number) {
  if (!probe) return
  const a = (probe.samples[name] ??= [])
  a.push(ms)
  if (a.length > MAX_SAMPLES) a.splice(0, a.length - MAX_SAMPLES)
}

/** 시작 표시. 같은 이름으로 다시 부르면 덮어쓴다. */
export function perfMark(name: string) {
  if (probe) probe.marks[name] = performance.now()
}

/** 표시가 있으면 그때부터 지금까지를 sample로 남기고 표시를 지운다. */
export function perfSince(mark: string, sample: string) {
  if (!probe) return
  const t = probe.marks[mark]
  if (t === undefined) return
  perfSample(sample, performance.now() - t)
  delete probe.marks[mark]
}
