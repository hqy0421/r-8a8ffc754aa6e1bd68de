/**
 * PrefetchRound coordinates one "trip" through an ordered list of selections.
 *
 * Every station is first reserved against the page byte allowance using the
 * catalog estimate (selection.bytes). The round keeps a small queue and pumps
 * it whenever budget or a lane frees:
 *
 *  - A trusted same-edition Content-Length smaller than the estimate is
 *    reconciled at header time: the meter releases the confirmed surplus
 *    immediately and the next affordable station is dispatched without
 *    waiting for the current body to finish.
 *  - A trusted length that exceeds the payable allowance stops that flight
 *    before its body is read; the undelivered body is never put on the shelf.
 *  - Without a trusted length the original estimate reservation stands; only
 *    extra fragments the allowance can still cover are received.
 *  - A brief enters the reusable shelf only after the transport has finished
 *    reading and actually decoded/verified the same station and edition.
 */
export class PrefetchRound {
  #meter;
  #shelf;
  #conditions;
  #transport;
  #emit;
  #now;

  #queue = [];
  #active = new Map();
  #outcomes = [];
  #jobs = new Set();
  #state = 'idle';
  #resolveIdle = null;
  #trigger = null;
  #total = 0;

  constructor({ meter, shelf, conditions, transport, emit, now = () => performance.now() }) {
    this.#meter = meter;
    this.#shelf = shelf;
    this.#conditions = conditions;
    this.#transport = transport;
    this.#emit = emit ?? (() => {});
    this.#now = now;
  }

  get running() {
    return this.#state === 'running';
  }

  isActive(key) {
    return this.#active.has(key);
  }

  /**
   * Run one round. Resolves with a summary after every queued selection has
   * been dispatched-and-settled or permanently skipped.
   */
  async run(selections, trigger = { kind: 'round' }) {
    if (this.#state === 'running') {
      throw new Error('整趟预取已在进行');
    }
    const list = Array.from(selections ?? []);
    this.#state = 'running';
    this.#queue = list.slice();
    this.#outcomes = [];
    this.#jobs.clear();
    this.#total = list.length;
    this.#trigger = trigger;
    this.#emit('round-start', {
      total: this.#total,
      keys: list.map(selection => selection.key),
      trigger,
    });
    if (!list.length) {
      this.#state = 'idle';
      const summary = this.#summary();
      this.#emit('round-end', summary);
      return summary;
    }
    // Install the idle resolver BEFORE pumping: a round whose queue is entirely
    // skippable/deferred-to-drain settles synchronously inside the first pump.
    const idle = new Promise(resolve => {
      this.#resolveIdle = resolve;
    });
    this.#pump();
    await idle;
    this.#state = 'idle';
    this.#resolveIdle = null;
    const summary = this.#summary();
    this.#emit('round-end', summary);
    return summary;
  }

  /** Cancel one in-flight station; the rest of the round keeps moving. */
  stop(key) {
    const row = this.#active.get(key);
    if (!row?.flight) {
      return false;
    }
    row.stopRequested = true;
    row.stopReason ??= 'user-stop';
    row.flight.cancel();
    this.#emit('warm-stop', { key, receipt: row.flight.id });
    return true;
  }

  /** Cancel every flight and drop the remaining queue (page dispose). */
  cancel() {
    for (const row of this.#active.values()) {
      row.stopRequested = true;
      row.stopReason ??= 'page-close';
      try {
        row.flight?.cancel();
      } catch {
        // The flight handle is best-effort during teardown.
      }
      this.#emit('warm-stop', { key: row.key, receipt: row.flight?.id ?? null });
    }
    this.#queue.length = 0;
  }

  snapshot() {
    return {
      running: this.#state === 'running',
      total: this.#total,
      settled: this.#outcomes.length,
      outcomes: this.#outcomes.map(outcome => ({ ...outcome })),
      active: [...this.#active.values()].map(row => ({
        key: row.key,
        ticket: row.ticket,
        profile: row.profile,
        receipt: row.flight?.id ?? null,
        estimate: row.estimate,
        declared: row.declared,
        read: row.read,
        status: row.status,
      })),
    };
  }

  #summary() {
    const counts = { total: this.#total, ready: 0, skipped: 0, stopped: 0, lost: 0 };
    let retainedBytes = 0;
    for (const outcome of this.#outcomes) {
      counts[outcome.status] = (counts[outcome.status] ?? 0) + 1;
      if (outcome.status === 'ready') {
        retainedBytes += outcome.bytes ?? 0;
      }
    }
    return {
      ...counts,
      retainedBytes,
      outcomes: this.#outcomes.map(outcome => ({ ...outcome })),
    };
  }

  /**
   * Decide whether the head selection can depart now. Budget/lane refusals are
   * deferrable: a header reconciliation or a settlement will pump again.
   * Everything else is a permanent skip for this round.
   */
  #gate(selection) {
    const conditions = this.#conditions.snapshot();
    const profile = conditions.profile;
    if (!conditions.allowsWarm) {
      return { dispatch: false, defer: false, reason: conditions.reason, profile };
    }
    if (this.#shelf.has(selection)) {
      return { dispatch: false, defer: false, reason: 'retained', profile };
    }
    if (this.#active.has(selection.key)) {
      return { dispatch: false, defer: false, reason: 'in-flight', profile };
    }
    const quote = this.#meter.quote(selection.bytes);
    if (quote.allowed) {
      return { dispatch: true, reason: null, profile };
    }
    return { dispatch: false, defer: true, reason: quote.reason, profile };
  }

  #pump() {
    if (this.#state !== 'running') {
      return;
    }
    while (this.#queue.length) {
      const selection = this.#queue[0];
      const gate = this.#gate(selection);
      if (gate.dispatch) {
        this.#queue.shift();
        this.#launch(selection, gate.profile);
        continue;
      }
      if (gate.defer) {
        if (this.#active.size === 0) {
          // No open ticket can release anything: drain the queue as skipped
          // instead of waiting forever for a balance change that cannot come.
          while (this.#queue.length) {
            const rest = this.#queue.shift();
            this.#recordSkip(rest, gate.reason, gate.profile);
          }
          this.#checkIdle();
        }
        return;
      }
      this.#queue.shift();
      this.#recordSkip(selection, gate.reason, gate.profile);
    }
    this.#checkIdle();
  }

  #recordSkip(selection, reason, profile) {
    const outcome = {
      key: selection.key,
      status: 'skipped',
      reason,
      profile: profile ?? this.#conditions.snapshot().profile,
      at: this.#now(),
    };
    this.#outcomes.push(outcome);
    this.#emit('warm-skipped', {
      key: selection.key,
      allowed: false,
      reason,
      profile: outcome.profile,
      trigger: this.#trigger,
    });
  }

  #onHeaders(row, info) {
    const declared = info?.declared ?? null;
    if (declared === null) {
      // No trusted length: keep the catalog estimate reservation untouched.
      this.#emit('warm-length', {
        key: row.key,
        ticket: row.ticket,
        trusted: false,
        estimate: row.estimate,
      });
      return { stop: false };
    }
    const verdict = this.#meter.acknowledge(row.ticket, declared);
    row.declared = declared;
    this.#emit('warm-length', {
      key: row.key,
      ticket: row.ticket,
      trusted: true,
      declared,
      estimate: row.estimate,
      released: verdict.released,
      grown: verdict.grown,
      payable: verdict.payable,
      available: verdict.available,
    });
    if (!verdict.payable) {
      row.stopRequested = true;
      row.stopReason = 'allowance';
      row.status = 'stopping';
      this.#emit('warm-overflow', {
        key: row.key,
        ticket: row.ticket,
        phase: 'headers',
        declared,
        reason: 'allowance',
        overage: verdict.overage,
        available: verdict.available,
      });
      return {
        stop: true,
        reason: 'allowance',
        message: '同版可信正文长度 ' + declared + ' B 超出可付额度，已停止读取',
        detail: { overage: verdict.overage },
      };
    }
    // The smaller (or still-affordable larger) length is already reflected in
    // the meter snapshot; pump immediately so the next affordable station
    // really departs while this body is still being received.
    this.#pump();
    return { stop: false };
  }

  #launch(selection, profile) {
    const reservation = this.#meter.reserve(selection.key, selection.bytes);
    if (!reservation.allowed) {
      this.#recordSkip(selection, reservation.reason, profile);
      return;
    }
    const row = {
      key: selection.key,
      selection,
      ticket: reservation.ticket,
      profile,
      estimate: selection.bytes,
      declared: null,
      read: 0,
      flight: null,
      stopRequested: false,
      stopReason: null,
      status: 'starting',
      trigger: this.#trigger,
    };
    this.#active.set(selection.key, row);

    let handle;
    const progress = cumulative => {
      row.read = cumulative;
      const verdict = this.#meter.accept(row.ticket, cumulative);
      this.#emit('warm-progress', {
        key: selection.key,
        bytes: cumulative,
        ticket: row.ticket,
      });
      if (!verdict.accepted) {
        row.stopRequested = true;
        row.stopReason = 'allowance';
        row.status = 'stopping';
        this.#emit('warm-overflow', {
          key: selection.key,
          ticket: row.ticket,
          phase: 'body',
          read: cumulative,
          reason: 'allowance',
          overage: verdict.overage,
        });
        handle?.cancel();
        throw new Error('正文额外片段超出可付额度，已停止接收');
      }
    };
    const onHeaders = info => this.#onHeaders(row, info);

    handle = this.#transport.start(selection, 'warm', profile, progress, { onHeaders });
    row.flight = handle;
    row.status = 'reading';
    this.#emit('warm-start', {
      key: selection.key,
      receipt: handle.id,
      profile,
      trigger: this.#trigger,
      ticket: row.ticket,
      estimate: row.estimate,
    });

    const job = (async () => {
      try {
        // BriefTransport only resolves after the body is fully read and
        // decodeBrief has verified station/edition/revision and call pattern.
        const { brief, id } = await handle.done;
        this.#shelf.put(selection, brief, id);
        row.status = 'ready';
        const outcome = {
          key: selection.key,
          status: 'ready',
          receipt: id,
          bytes: brief.bytes,
          profile,
          at: this.#now(),
        };
        this.#outcomes.push(outcome);
        this.#emit('warm-ready', { key: selection.key, receipt: id, bytes: brief.bytes });
      } catch (error) {
        const status = row.stopRequested ? 'stopped' : 'lost';
        row.status = status;
        const reason = row.stopReason || error?.message || 'failed';
        this.#outcomes.push({
          key: selection.key,
          status,
          reason,
          receipt: handle.id,
          profile,
          at: this.#now(),
        });
        this.#emit('warm-lost', { key: selection.key, receipt: handle.id, reason, status });
      } finally {
        this.#active.delete(selection.key);
        const settlement = this.#meter.finish(row.ticket);
        this.#emit('warm-settled', settlement);
        this.#pump();
        this.#checkIdle();
      }
    })();
    this.#jobs.add(job);
    job.finally(() => this.#jobs.delete(job));
  }

  #checkIdle() {
    if (
      this.#state === 'running' &&
      this.#queue.length === 0 &&
      this.#active.size === 0 &&
      this.#resolveIdle
    ) {
      const resolve = this.#resolveIdle;
      this.#resolveIdle = null;
      resolve();
    }
  }
}
