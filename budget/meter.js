function limitValue(value, name, max) {
  if (!Number.isSafeInteger(value) || value < 0 || value > max) {
    throw new RangeError('Out of range: ' + name);
  }
  return value;
}

export const MAX_BODY_BYTES = 16777216;

export class ByteMeter {
  #limit;
  #lanes;
  #open = new Map();
  #paid = 0;
  #totals = new Map();
  #next = 0;

  constructor(limit = 32768, lanes = 2) {
    this.configure(limit, lanes);
  }

  configure(limit, lanes) {
    const bytes = limitValue(limit, 'page allowance', 16777216);
    const count = limitValue(lanes, 'parallel departures', 12);
    this.#limit = bytes;
    this.#lanes = count;
  }

  #commitment(row) {
    // Before trusted headers the catalog estimate is the reserved seat and bytes
    // already read may already have grown past it. Once a same-edition Content-Length
    // is trusted it replaces the estimate: a smaller declared length frees the
    // confirmed surplus immediately, while a larger one commits the real size.
    return row.declared === null
      ? Math.max(row.estimate, row.read)
      : Math.max(row.declared, row.read);
  }

  snapshot() {
    let reserved = 0;
    for (const row of this.#open.values()) {
      reserved += this.#commitment(row);
    }
    const balance = this.#limit - reserved - this.#paid;
    return {
      limit: this.#limit,
      lanes: this.#lanes,
      paid: this.#paid,
      reserved,
      available: Math.max(0, balance),
      overage: Math.max(0, -balance),
      freeLanes: Math.max(0, this.#lanes - this.#open.size),
      active: this.#open.size,
      byKey: Object.fromEntries(this.#totals),
    };
  }

  quote(estimate) {
    limitValue(estimate, 'estimate', 1048576);
    const state = this.snapshot();
    if (!state.freeLanes) {
      return { allowed: false, reason: 'lanes' };
    }
    if (estimate > state.available) {
      return { allowed: false, reason: 'allowance' };
    }
    return { allowed: true, reason: null };
  }

  reserve(key, estimate) {
    const decision = this.quote(estimate);
    if (!decision.allowed) {
      return decision;
    }
    const ticket = ++this.#next;
    this.#open.set(ticket, {
      key,
      estimate,
      read: 0,
      declared: null,
    });
    return { ...decision, ticket };
  }

  progress(ticket, cumulative) {
    const row = this.#open.get(ticket);
    if (!row) {
      return false;
    }
    limitValue(cumulative, 'body bytes', MAX_BODY_BYTES);
    if (cumulative < row.read) {
      throw new RangeError('Body byte count moved backwards');
    }
    row.read = cumulative;
    return true;
  }

  /**
   * Reconcile an open ticket with a trusted same-edition Content-Length.
   * The reservation is re-committed at once, so surplus from a smaller
   * declared length becomes available to later stations before this flight
   * finishes. Returns whether the declared length is payable under the current
   * page allowance (including every other open ticket and already paid bytes).
   */
  acknowledge(ticket, length) {
    const row = this.#open.get(ticket);
    if (!row) {
      return null;
    }
    limitValue(length, 'declared length', MAX_BODY_BYTES);
    const before = this.#commitment(row);
    row.declared = length;
    const commitment = this.#commitment(row);
    const state = this.snapshot();
    return {
      ticket,
      key: row.key,
      estimate: row.estimate,
      read: row.read,
      declared: length,
      commitment,
      released: Math.max(0, before - commitment),
      grown: Math.max(0, commitment - before),
      payable: state.overage === 0,
      available: state.available,
      reserved: state.reserved,
      overage: state.overage,
    };
  }

  /**
   * Record cumulative received bytes and enforce the payable allowance.
   * With no trusted length the catalog estimate stays the reserved seat;
   * extra fragments that would make the commitment exceed the allowance are
   * reported as unaffordable so the reader can stop before accumulating more.
   */
  accept(ticket, cumulative) {
    const row = this.#open.get(ticket);
    if (!row) {
      return { accepted: false, reason: 'ticket', read: 0, available: 0, overage: 0 };
    }
    limitValue(cumulative, 'body bytes', MAX_BODY_BYTES);
    if (cumulative < row.read) {
      throw new RangeError('Body byte count moved backwards');
    }
    row.read = cumulative;
    const state = this.snapshot();
    return {
      accepted: state.overage === 0,
      reason: state.overage === 0 ? null : 'allowance',
      read: cumulative,
      available: state.available,
      overage: state.overage,
    };
  }

  declared(ticket) {
    const row = this.#open.get(ticket);
    return row ? row.declared : null;
  }

  finish(ticket) {
    const row = this.#open.get(ticket);
    if (!row) {
      return null;
    }
    this.#open.delete(ticket);
    this.#paid += row.read;
    const prior = this.#totals.get(row.key) ?? 0;
    this.#totals.set(row.key, prior + row.read);
    return {
      key: row.key,
      paid: row.read,
      released: Math.max(0, row.estimate - row.read),
    };
  }
}
