// 로그 data 검증 규칙. 저장소에는 지어낸 샘플(schema/log-data-schema.json)만 있다. log-row.ts 를 고치면
// node scripts/generate-log-data-schema.mjs 로 다시 만든다.
import schema from '#schema/log-data-schema.json' with { type: 'json' }
import type { DataRule } from './log-validation.ts'

export const logDataSchemas = schema as unknown as Record<string, DataRule>
