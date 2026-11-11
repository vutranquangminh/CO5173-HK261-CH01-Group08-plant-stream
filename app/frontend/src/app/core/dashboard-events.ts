import { Injectable, InjectionToken, inject } from '@angular/core';
import { Observable } from 'rxjs';
import { AlertSnapshot, ApiEnvelope, Filters, Section, Snapshot, emptySnapshot } from './models';

export const EVENT_SOURCE = new InjectionToken<(url: string) => EventSource>('EventSource factory', {
  providedIn: 'root', factory: () => (url) => new EventSource(url),
});
export interface LiveState {
  loading: boolean;
  data: Snapshot;
  alerts: AlertSnapshot;
  error: string;
  connection: 'connecting' | 'live' | 'reconnecting' | 'paused' | 'demo';
}
export const emptyLive = (day: string): LiveState => ({
  loading: true, data: emptySnapshot(day), alerts: {items: [], hasMore: false, provenance: ''},
  error: '', connection: 'connecting',
});

@Injectable({providedIn: 'root'})
export class DashboardEvents {
  private readonly create = inject(EVENT_SOURCE);
  watch(section: Section, filters: Filters): Observable<LiveState> {
    return new Observable((subscriber) => {
      const query = new URLSearchParams({section, solution: filters.solution, day: filters.day,
        line: filters.line, machine: filters.machine, material: filters.material, batch: filters.batch});
      const source = this.create(`/api/v1/dashboard/events?${query}`);
      let current = emptyLive(filters.day);
      subscriber.next(current);
      source.addEventListener('dashboard', (event) => {
        try {
          const envelope = JSON.parse((event as MessageEvent).data) as ApiEnvelope<{
            snapshot: Snapshot; alerts: AlertSnapshot;
          }>;
          if (envelope.code !== 'SUCCESS' || envelope.meta.solution !== filters.solution ||
              !['mock', 'cassandra'].includes(envelope.meta.source) ||
              !envelope.data?.snapshot || !Array.isArray(envelope.data?.alerts?.items)) {
            throw new Error('Invalid dashboard stream payload.');
          }
          const provenance = `Spring SSE · ${envelope.meta.source === 'mock' ? 'mock' : 'Cassandra'}`;
          current = {loading: false, data: {...envelope.data.snapshot, fetchedAt: envelope.timestamp, provenance},
            alerts: {...envelope.data.alerts, provenance}, error: '', connection: 'live'};
          subscriber.next(current);
        } catch {
          subscriber.error(new Error('Invalid dashboard stream payload. Refresh to reconnect.'));
        }
      });
      for (const name of ['stream-error', 'history-error']) source.addEventListener(name, (event) => {
        let message = 'Dashboard data unavailable.';
        try { message = JSON.parse((event as MessageEvent).data).message || message; } catch { /* use generic message */ }
        current = {...current, loading: false, error: message, connection: 'reconnecting'};
        subscriber.next(current);
      });
      source.onerror = () => {
        // EventSource reconnects itself. Keep the last real snapshot and make its stale state visible.
        current = {...current, loading: false, error: 'Live connection interrupted; reconnecting…', connection: 'reconnecting'};
        subscriber.next(current);
      };
      return () => source.close();
    });
  }
}
