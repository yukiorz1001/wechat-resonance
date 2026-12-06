// Bark push to yuki's phone when the Bridge gives up waking Claude.
// BARK_URL looks like https://api.day.app/<device key>. Never log it: the key is in the URL.
export async function sendBark(
  barkUrl: string | undefined,
  title: string,
  body: string,
  log: (message: string) => void = console.log,
): Promise<void> {
  const url = barkUrl?.trim().replace(/\/+$/, "");
  if (!url) return;
  try {
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json; charset=utf-8" },
      body: JSON.stringify({ title, body, group: "CY-微信", level: "timeSensitive" }),
      signal: AbortSignal.timeout(10_000),
    });
    await response.text().catch(() => "");
    if (!response.ok) log(`Bark alert failed: status=${response.status}`);
  } catch (error) {
    log(`Bark alert failed: errorClass=${error instanceof Error ? error.name : "unknown"}`);
  }
}
