import { decodeBrief } from '../catalog/brief.js';

export const MAX_BRIEF_BYTES = 1048576;

/**
 * Parse a Content-Length that can be trusted as the exact body length.
 * A missing header or a non-canonical/unsafe value means "no trusted length":
 * callers must keep the catalog reservation instead of reconciling to it.
 */
export function parseDeclaredLength(value) {
  if (value === null || value === undefined) {
    return null;
  }
  const text = String(value).trim();
  if (!/^\d+$/.test(text)) {
    return null;
  }
  const length = Number(text);
  if (!Number.isSafeInteger(length) || length > MAX_BRIEF_BYTES) {
    return null;
  }
  return length;
}

export class TransferBudgetStop extends Error {
  constructor(reason, message, detail = {}) {
    super(message || ('传输按额度策略停止：' + reason));
    this.name = 'TransferBudgetStop';
    this.code = reason;
    this.detail = detail;
  }
}

function verifyResponse(response, selection, id) {
  if (!response.ok) {
    throw new Error('Origin returned HTTP ' + response.status);
  }
  if (response.headers.get('x-warmroute-transfer') !== id) {
    throw new Error('Response receipt mismatch');
  }
  if (response.headers.get('x-warmroute-revision') !== selection.revision) {
    throw new Error('Response no longer matches this issue');
  }
  if (!response.body) {
    throw new Error('Browser did not expose response stream');
  }
}

async function readBody(response, selection, onChunk) {
  const reader = response.body.getReader();
  const parts = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      total += value.byteLength;
      onChunk(value.byteLength);
      if (total > MAX_BRIEF_BYTES) {
        throw new RangeError('Brief exceeds the maximum scheduled body size');
      }
      parts.push(value);
    }
  } catch (error) {
    await reader.cancel().catch(() => {});
    throw error;
  } finally {
    reader.releaseLock();
  }
  const declared = parseDeclaredLength(response.headers.get('content-length'));
  if (declared !== null && declared !== total) {
    throw new Error('Received incomplete body');
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    body.set(part, offset);
    offset += part.byteLength;
  }
  return decodeBrief(body, selection);
}

export class BriefTransport {
  constructor({ journal, request = (url, options) => globalThis.fetch(url, options) }) {
    this.journal = journal;
    this.request = request;
  }

  start(selection, purpose, profile, progress = () => {}, hooks = {}) {
    const { id, url } = this.journal.begin(selection, purpose, profile);
    const controller = new AbortController();
    const done = this.#receive({
      id,
      url,
      purpose,
      selection,
      signal: controller.signal,
      abort: () => controller.abort(),
      progress,
      onHeaders: hooks.onHeaders ?? null,
    });
    return {
      id,
      done,
      cancel: () => controller.abort(),
    };
  }

  async #receive({ id, url, purpose, selection, signal, abort, progress, onHeaders }) {
    try {
      const response = await this.request(url, {
        signal,
        cache: 'no-store',
        credentials: 'same-origin',
        priority: purpose === 'warm' ? 'low' : 'high',
      });
      this.journal.headers(id, response);
      // Every check above establishes that the header belongs to this exact
      // transfer and the same station/edition revision, so a parseable
      // Content-Length is a trusted same-edition length at this point.
      verifyResponse(response, selection, id);
      const declared = parseDeclaredLength(response.headers.get('content-length'));
      if (onHeaders) {
        const decision = await onHeaders({ response, declared });
        if (decision && decision.stop) {
          abort();
          throw new TransferBudgetStop(
            decision.reason ?? 'allowance',
            decision.message,
            { declared, ...(decision.detail ?? {}) },
          );
        }
      }
      const brief = await readBody(response, selection, size => {
        const total = this.journal.chunk(id, size);
        progress(total, size);
      });
      this.journal.end(id, 'complete');
      return { id, brief };
    } catch (error) {
      this.journal.end(id, signal.aborted ? 'aborted' : 'failed', error);
      throw error;
    }
  }
}
