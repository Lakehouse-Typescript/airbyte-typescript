const MAX_ERROR_RESPONSE_BODY_BYTES = 16 * 1024;

export async function readErrorResponseBody(response: Response): Promise<string> {
  const body = response.body;
  if (body === null) return '';

  const reader = body.getReader();
  const decoder = new TextDecoder();
  const chunks: string[] = [];
  let bytesRead = 0;

  try {
    while (bytesRead < MAX_ERROR_RESPONSE_BODY_BYTES) {
      const { done, value } = await reader.read();
      if (done) {
        chunks.push(decoder.decode());
        return chunks.join('');
      }

      const byteCount = Math.min(value.byteLength, MAX_ERROR_RESPONSE_BODY_BYTES - bytesRead);
      bytesRead += byteCount;
      chunks.push(decoder.decode(value.subarray(0, byteCount), { stream: true }));

      if (byteCount < value.byteLength || bytesRead >= MAX_ERROR_RESPONSE_BODY_BYTES) {
        await reader.cancel().catch(() => undefined);
        break;
      }
    }

    chunks.push(decoder.decode());
    return chunks.join('');
  } catch {
    await reader.cancel().catch(() => undefined);
    return '';
  } finally {
    reader.releaseLock();
  }
}

export async function readErrorResponseJson(response: Response): Promise<unknown> {
  const text = await readErrorResponseBody(response);
  if (text.length === 0) return undefined;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return undefined;
  }
}
