export async function readJson(
  response: Response,
  limit: number,
  sizeError: string,
): Promise<unknown> {
  const reader = response.body!.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > limit) throw new Error(sizeError);
      chunks.push(value);
    }
  } finally {
    await reader.cancel();
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

// The start of a failed response's body, for an error message. A body that cannot be read must
// not replace the HTTP status in that message, so a read error ends the text early.
export async function readStart(response: Response, limit = 2000): Promise<string> {
  const reader = response.body?.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (reader && size <= limit) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      chunks.push(value);
    }
  } catch {
    // Quote what arrived.
  } finally {
    await reader?.cancel().catch(() => {});
  }
  const text = Buffer.concat(chunks).subarray(0, limit).toString('utf8').trim();
  return size > limit ? `${text}…` : text;
}
