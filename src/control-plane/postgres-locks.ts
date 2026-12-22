// PostgreSQL advisory locks are database-wide, so include the control-plane schema.
export function scopedAdvisoryKeyFor(keyExpression: string): string {
  return `hashtextextended(current_schema() || ':' || (${keyExpression})::text, 0)`;
}

export const scopedAdvisoryKey = scopedAdvisoryKeyFor('$1');
