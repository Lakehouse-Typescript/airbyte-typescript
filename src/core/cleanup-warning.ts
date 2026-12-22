export async function reportCleanupWarning(
  message: string,
  onWarning?: (message: string) => void | Promise<void>,
): Promise<void> {
  if (onWarning !== undefined) {
    try {
      await onWarning(message);
      return;
    } catch {
      // Fall back to a process warning if the listener fails.
    }
  }
  process.emitWarning(message);
}
