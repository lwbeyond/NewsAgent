function errorDetail(error) {
  if (!error) {
    return "unknown network error";
  }

  const parts = [];
  if (error.message) {
    parts.push(error.message);
  }
  if (error.cause?.code) {
    parts.push(`code=${error.cause.code}`);
  }
  if (error.cause?.message && error.cause.message !== error.message) {
    parts.push(error.cause.message);
  }
  return parts.join("; ");
}

export async function fetchWithTimeout(url, options = {}, timeoutMs = 15000) {
  try {
    return await fetch(url, {
      ...options,
      signal: AbortSignal.timeout(timeoutMs)
    });
  } catch (error) {
    const message = `Request failed for ${url}: ${errorDetail(error)}`;
    const wrapped = new Error(message);
    wrapped.cause = error;
    throw wrapped;
  }
}
