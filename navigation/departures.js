export class Departures {
  #active = new Map();
  #meter;
  #shelf;
  #conditions;
  #transport;
  #emit;

  constructor({ meter, shelf, conditions, transport, emit }) {
    this.#meter = meter;
    this.#shelf = shelf;
    this.#conditions = conditions;
    this.#transport = transport;
    this.#emit = emit;
  }

  inspect(selection) {
    const conditions = this.#conditions.snapshot();
    const base = { profile: conditions.profile, key: selection.key };
    if (!conditions.allowsWarm) {
      return { ...base, allowed: false, reason: conditions.reason };
    }
    if (this.#shelf.has(selection)) {
      return { ...base, allowed: false, reason: 'retained' };
    }
    if (this.#active.has(selection.key)) {
      return { ...base, allowed: false, reason: 'in-flight' };
    }
    return { ...base, ...this.#meter.quote(selection.bytes) };
  }

  async attempt(selection, trigger = { kind: 'manual' }) {
    const decision = this.inspect(selection);
    if (!decision.allowed) {
      this.#emit('warm-skipped', { ...decision, trigger });
      return decision;
    }
    const reservation = this.#meter.reserve(selection.key, selection.bytes);
    if (!reservation.allowed) {
      this.#emit('warm-skipped', { ...decision, ...reservation, trigger });
      return reservation;
    }
    let flight;
    let stopReason = null;
    const progress = bytes => {
      const verdict = this.#meter.accept(reservation.ticket, bytes);
      this.#emit('warm-progress', {
        key: selection.key,
        bytes,
        ticket: reservation.ticket,
      });
      if (!verdict.accepted) {
        stopReason = 'allowance';
        flight?.cancel();
        throw new Error('正文额外片段超出可付额度，已停止接收');
      }
      return true;
    };
    const onHeaders = ({ declared }) => {
      const row = this.#active.get(selection.key);
      if (declared === null) {
        this.#emit('warm-length', {
          key: selection.key,
          ticket: reservation.ticket,
          trusted: false,
          estimate: selection.bytes,
        });
        return { stop: false };
      }
      const verdict = this.#meter.acknowledge(reservation.ticket, declared);
      if (row) {
        row.declared = declared;
      }
      this.#emit('warm-length', {
        key: selection.key,
        ticket: reservation.ticket,
        trusted: true,
        declared,
        estimate: selection.bytes,
        released: verdict.released,
        grown: verdict.grown,
        payable: verdict.payable,
        available: verdict.available,
      });
      if (!verdict.payable) {
        stopReason = 'allowance';
        this.#emit('warm-overflow', {
          key: selection.key,
          ticket: reservation.ticket,
          phase: 'headers',
          declared,
          reason: 'allowance',
          overage: verdict.overage,
        });
        return {
          stop: true,
          reason: 'allowance',
          message: '同版可信正文长度 ' + declared + ' B 超出可付额度，已停止读取',
        };
      }
      return { stop: false };
    };
    try {
      flight = this.#transport.start(selection, 'warm', decision.profile, progress, { onHeaders });
      this.#active.set(selection.key, {
        flight,
        ticket: reservation.ticket,
        profile: decision.profile,
        estimate: selection.bytes,
        declared: null,
        stopReason: null,
      });
      this.#emit('warm-start', {
        key: selection.key,
        receipt: flight.id,
        profile: decision.profile,
        trigger,
      });
      const { brief, id } = await flight.done;
      this.#shelf.put(selection, brief, id);
      this.#emit('warm-ready', {
        key: selection.key,
        receipt: id,
        bytes: brief.bytes,
      });
      return { allowed: true, ready: true, receipt: id };
    } catch (error) {
      this.#emit('warm-lost', {
        key: selection.key,
        receipt: flight?.id,
        reason: stopReason || error.message,
      });
      return { allowed: true, ready: false, reason: stopReason || error.message };
    } finally {
      this.#active.delete(selection.key);
      const settlement = this.#meter.finish(reservation.ticket);
      this.#emit('warm-settled', settlement);
    }
  }

  stop(key) {
    const row = this.#active.get(key);
    if (!row) {
      return false;
    }
    row.flight.cancel();
    this.#emit('warm-stop', { key, receipt: row.flight.id });
    return true;
  }

  snapshot() {
    return Array.from(this.#active, ([key, row]) => ({
      key,
      ticket: row.ticket,
      profile: row.profile,
      receipt: row.flight.id,
      estimate: row.estimate,
      declared: row.declared ?? null,
    }));
  }
}
