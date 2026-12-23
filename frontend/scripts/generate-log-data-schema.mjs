// The runtime validator and every discriminated data type share this source.
//   node scripts/generate-log-data-schema.mjs [--check]        repository sample (src/types/log-row.ts)
//   node scripts/generate-log-data-schema.mjs ../data/schema   real schema outside the repository: reads and writes there
import ts from 'typescript'
import { readFileSync, writeFileSync } from 'node:fs'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { resolve } from 'node:path'

const external = process.argv.slice(2).find((arg) => !arg.startsWith('--'))
const base = external ? pathToFileURL(`${resolve(external)}/`) : null
const sourcePath = base ? new URL('log-row.ts', base) : new URL('../src/types/log-row.ts', import.meta.url)
const source = ts.createSourceFile(fileURLToPath(sourcePath), readFileSync(sourcePath, 'utf8'), ts.ScriptTarget.Latest, true)
const declaration = source.statements.find((node) => ts.isInterfaceDeclaration(node) && node.name.text === 'DataByType')
if (!declaration) throw new Error('DataByType is missing')

function rule(node) {
  switch (node.kind) {
    case ts.SyntaxKind.StringKeyword: return 'string'
    case ts.SyntaxKind.NumberKeyword: return 'number'
    case ts.SyntaxKind.BooleanKeyword: return 'boolean'
    case ts.SyntaxKind.TypeReference:
      if (node.typeName.getText(source) === 'Int') return 'integer'
      if (node.typeName.getText(source) === 'Float') return 'number'
      break
    case ts.SyntaxKind.LiteralType:
      if (node.literal.kind === ts.SyntaxKind.NullKeyword) return 'null'
      break
    case ts.SyntaxKind.ArrayType: return { array: rule(node.elementType) }
    case ts.SyntaxKind.TupleType: return { tuple: node.elements.map(rule) }
    case ts.SyntaxKind.UnionType: return { union: node.types.map(rule) }
    case ts.SyntaxKind.TypeLiteral:
      return { object: Object.fromEntries(node.members.map((field) => {
        if (!ts.isPropertySignature(field)) throw new Error(`Unsupported member: ${field.getText(source)}`)
        return [field.name.text, { rule: rule(field.type), optional: Boolean(field.questionToken) }]
      })) }
  }
  throw new Error(`Unsupported data type: ${node.getText(source)}`)
}

const schemas = Object.fromEntries(declaration.members.map((field) => [field.name.text, rule(field.type)]))
const output = `${JSON.stringify(schemas, null, 2)}\n`
const destination = base ? new URL('log-data-schema.json', base) : new URL('../src/schema/log-data-schema.json', import.meta.url)
const paths = new Set()
function collectPaths(schema, prefix = '') {
  if (typeof schema === 'string') {
    if (prefix && schema !== 'null') paths.add(prefix)
    return
  }
  if ('object' in schema) {
    for (const [key, field] of Object.entries(schema.object)) {
      const path = prefix ? `${prefix}.${key}` : key
      collectPaths(field.rule, path)
    }
  } else if ('union' in schema) schema.union.forEach((part) => collectPaths(part, prefix))
  // A data condition compares one scalar. Array membership/indices need a separate
  // contract; neither array containers nor their descendants are scalar paths.
}
Object.values(schemas).forEach((schema) => collectPaths(schema))
const pathText = `${JSON.stringify([...paths].sort(), null, 2)}\n`
const pathDestinations = base
  ? [new URL('log-data-paths.json', base)]
  : ['../../backend/src/main/resources/log-data-paths.json', '../../rust/api/resources/log-data-paths.json'].map((p) => new URL(p, import.meta.url))
for (const [file, content] of [[destination, output], ...pathDestinations.map((file) => [file, pathText])]) {
  if (process.argv.includes('--check')) {
    if (readFileSync(file, 'utf8') !== content) throw new Error(`DataByType drift detected in ${file.pathname}; regenerate the schemas`)
  } else {
    writeFileSync(file, content)
  }
}
console.log(`${Object.keys(schemas).length} log data schemas and ${paths.size} property paths ${process.argv.includes('--check') ? 'verified' : 'generated'}`)
