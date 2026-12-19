// Strip manual Content-Length header added by @polkadot/rpc-provider HttpProvider
// so npm undici v7 (used by proxy-pool.mjs) does not throw UND_ERR_INVALID_ARG.
const _origFetch = globalThis.fetch;
if (typeof _origFetch === 'function' && !globalThis.__flopContentLengthSanitized) {
  globalThis.__flopContentLengthSanitized = true;
  globalThis.fetch = function sanitizedFetch(input, init) {
    if (init && init.headers && typeof init.headers === 'object' && !Array.isArray(init.headers) && !(init.headers instanceof Headers)) {
      if ('Content-Length' in init.headers || 'content-length' in init.headers) {
        const cleanHeaders = { ...init.headers };
        delete cleanHeaders['Content-Length'];
        delete cleanHeaders['content-length'];
        init = { ...init, headers: cleanHeaders };
      }
    }
    return _origFetch(input, init);
  };
}
