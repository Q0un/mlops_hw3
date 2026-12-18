import { createInterface } from 'node:readline'
import { pathToFileURL } from 'node:url'
import { join } from 'node:path'

const [directory, packagePath] = process.argv.slice(2)
const { PGlite } = await import(pathToFileURL(join(packagePath, 'dist/index.js')))
const { vector } = await import(pathToFileURL(join(packagePath, 'dist/vector/index.js')))
const db = await PGlite.create(directory, { extensions: { vector } })
const input = createInterface({ input: process.stdin })
for await (const line of input) {
  try {
    const { sql, values } = JSON.parse(line)
    const result = await db.query(sql, values)
    process.stdout.write(JSON.stringify({ rows: result.rows }) + '\n')
  } catch (error) {
    process.stdout.write(JSON.stringify({ error: error.message, code: error.code }) + '\n')
  }
}
await db.close()
