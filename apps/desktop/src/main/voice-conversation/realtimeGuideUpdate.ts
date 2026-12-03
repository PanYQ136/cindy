import type { RealtimeVoiceGuide } from '../../shared/realtimeVoice.js';

export const REALTIME_GUIDE_OUTDATED = 'realtime_guide_outdated';
export const REALTIME_GUIDE_SOCKET_CLOSED = 'realtime_guide_socket_closed';

const TERMINAL_CLOSE_CODES = new Set([1008, 4001, 4003, 4401, 4403]);
export function isRealtimeTerminalClose(code: number | undefined): boolean {
  return code !== undefined && TERMINAL_CLOSE_CODES.has(code);
}

export class RealtimeGuideOutdatedError extends Error {
  constructor(readonly canRedial = false) {
    super(REALTIME_GUIDE_OUTDATED);
  }
}

/** Correlates errors and applies at most one guide recovery on this transport.
 * The owning call/preview also limits refreshes across transport replacements. */
export class RealtimeGuideUpdate {
  private updateId?: string;
  private timer?: ReturnType<typeof setTimeout>;
  private state: 'idle' | 'refreshing' | 'awaiting' | 'finished' = 'idle';

  constructor(private readonly deps: {
    refresh(): Promise<RealtimeVoiceGuide>;
    resend(guide: RealtimeVoiceGuide): boolean;
    fail(error: RealtimeGuideOutdatedError): void;
  }) {}

  get recovering(): boolean {
    return this.state === 'refreshing' || this.state === 'awaiting';
  }

  get attempted(): boolean {
    return this.state !== 'idle';
  }

  /** A socket loss is only eligible for redial before the one retry is sent. */
  disconnected(code?: number): RealtimeGuideOutdatedError | undefined {
    if (!this.recovering || isRealtimeTerminalClose(code)) return;
    return new RealtimeGuideOutdatedError(this.state === 'refreshing');
  }

  tag<T extends object>(update: T): T & { event_id: string } {
    const event_id = `cindy_update_${crypto.randomUUID()}`;
    this.updateId = event_id;
    return { ...update, event_id };
  }

  handleError(event: { type?: unknown; error?: { code?: unknown; event_id?: unknown } | null }): boolean {
    if (event.type !== 'error' || event.error?.code !== REALTIME_GUIDE_OUTDATED) return false;
    if (!this.updateId || event.error.event_id !== this.updateId || this.state === 'refreshing') return true;
    if (this.attempted) {
      this.fail();
      return true;
    }
    this.state = 'refreshing';
    this.timer = setTimeout(() => this.fail(), 30_000);
    void this.deps.refresh().then(guide => {
      if (this.state !== 'refreshing') return;
      this.state = 'awaiting';
      if (!this.deps.resend(guide) && this.state === 'awaiting') this.state = 'refreshing';
    }).catch(() => {
      if (this.recovering) this.fail();
    });
    return true;
  }

  acknowledge(): void {
    if (this.state === 'awaiting') this.stop();
  }

  private fail(): void {
    this.stop();
    this.deps.fail(new RealtimeGuideOutdatedError());
  }

  stop(): void {
    clearTimeout(this.timer);
    this.state = 'finished';
  }
}
