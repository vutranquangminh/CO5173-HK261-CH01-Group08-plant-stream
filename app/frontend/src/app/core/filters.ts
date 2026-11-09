import { Injectable, signal } from '@angular/core';
import { Filters } from './models';
@Injectable({ providedIn: 'root' })
export class FilterStore {
  readonly values = signal<Filters>({
    source: 'api',
    solution: 'A',
    day: plantDay(),
    line: 'L1',
    machine: 'L1-CAPPER',
    material: 'CAP',
    batch: batchFromSearch(globalThis.location?.search ?? ''),
  });
  update(patch: Partial<Filters>) {
    this.values.update((value) => ({ ...value, ...patch }));
  }
}
export function batchFromSearch(search: string): string {
  const batch = new URLSearchParams(search).get('batch');
  return batch && batch === batch.trim() && batch.length <= 128 ? batch : 'BATCH-001';
}
export function plantDay(date = new Date()): string {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Ho_Chi_Minh',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(date);
}
export function nextDate(day: string, offset = 1): string {
  const date = new Date(`${day}T00:00:00Z`);
  date.setUTCDate(date.getUTCDate() + offset);
  return date.toISOString().slice(0, 10);
}
export function healthRanges(day: string): { day: string; from: string; to: string }[] {
  // A complete plant day split into <=360 one-minute rows; API max500 per request.
  return [0, 6, 12, 18].map((hour) => ({
    day,
    from: `${day}T${String(hour).padStart(2, '0')}:00:00+07:00`,
    to:
      hour === 18
        ? `${nextDate(day)}T00:00:00+07:00`
        : `${day}T${String(hour + 6).padStart(2, '0')}:00:00+07:00`,
  }));
}
