const enc = new TextEncoder();

export const retry = async <T>(
  fn: (attempt: number) => T | Promise<T>,
  times: number,
  delayMs: number,
  attempt = 0
): Promise<T> => {
  try {
    return await fn(attempt);
  } catch (error) {
    if (attempt + 1 >= times) throw error;
    await scheduler.wait(delayMs);
    return await retry(fn, times, delayMs, attempt + 1);
  }
};

export const scoped = (user: string, id: string) => `${user}:${id}`;
export const quote = (s: string) => `'${s.replaceAll("'", String.raw`'\''`)}'`;
export const write = (path: string) => `mkdir -p "$(dirname ${quote(path)})" && cat > ${quote(path)}`;
export const sha256 = async (s: string) => new Uint8Array(await crypto.subtle.digest("SHA-256", enc.encode(s))).toHex();
export const uuid = (h: string) =>
  `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
