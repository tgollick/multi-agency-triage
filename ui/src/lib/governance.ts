export function isRedacted(value: string | null): value is string {
  return value !== null && value.startsWith("REDACTED: ");
}
