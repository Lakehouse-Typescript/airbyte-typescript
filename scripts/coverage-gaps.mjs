import { readFile } from 'node:fs/promises';
import { relative, resolve } from 'node:path';

const limit = Number(process.argv[2] ?? 30);
if (!Number.isSafeInteger(limit) || limit < 1) throw new Error('The limit must be a positive integer');

const report = JSON.parse(await readFile(resolve('coverage/coverage-summary.json'), 'utf8'));
const rows = Object.entries(report)
  .filter(([name]) => name !== 'total')
  .map(([name, metrics]) => ({
    file: relative(process.cwd(), name),
    missing: metrics.lines.total - metrics.lines.covered,
    lines: metrics.lines.pct,
    branches: metrics.branches.pct,
    functions: metrics.functions.pct,
  }))
  .sort((a, b) => b.missing - a.missing || a.file.localeCompare(b.file))
  .slice(0, limit);

console.table(rows);
