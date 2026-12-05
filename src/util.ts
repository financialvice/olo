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
