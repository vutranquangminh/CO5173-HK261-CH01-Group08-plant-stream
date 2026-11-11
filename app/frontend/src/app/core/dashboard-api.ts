import { HttpClient, HttpParams } from '@angular/common/http';
import { Injectable, inject } from '@angular/core';
import { Observable, catchError, forkJoin, map, of, throwError } from 'rxjs';
import {
  Alert,
  AlertSnapshot,
  ApiEnvelope,
  Bottle,
  Defect,
  Filters,
  Forecast,
  Health,
  Inventory,
  LINES,
  MACHINES,
  MATERIALS,
  Oee,
  Page,
  RepairPlan,
  Section,
  Snapshot,
  Trace,
  emptySnapshot,
} from './models';
import { healthRanges, nextDate } from './filters';
import { ApiFailure } from './error.interceptor';

@Injectable({ providedIn: 'root' })
export class DashboardApi {
  private readonly http = inject(HttpClient);
  private get<T>(
    path: string,
    f: Filters,
    query: Record<string, string | string[]> = {},
  ): Observable<ApiEnvelope<T>> {
    let params = new HttpParams().set('solution', f.solution);
    Object.entries(query).forEach(([key, value]) => {
      for (const item of Array.isArray(value) ? value : [value]) params = params.append(key, item);
    });
    return this.http.get<ApiEnvelope<T>>(`/api/v1${path}`, { params });
  }
  private source(...responses: ApiEnvelope<unknown>[]): string {
    const sources = new Set(responses.map((r) => r.meta.source));
    if (sources.size !== 1) throw new Error('API responses have inconsistent data sources.');
    return sources.has('mock') ? 'Spring API · mock' : 'Spring API · Cassandra';
  }
  load(section: Section, f: Filters): Observable<Snapshot> {
    const empty = () => ({ ...emptySnapshot(f.day), fetchedAt: new Date().toISOString() });
    const day = { day: f.day };
    if (section === 'production')
      return forkJoin({
        trend: this.get<Page<Oee>>(`/production/lines/${encodeURIComponent(f.line)}/oee`, f, {
          ...day,
          limit: '60',
        }),
        overview: forkJoin(
          LINES.map((line) =>
            this.get<Page<Oee>>(`/production/lines/${line}/oee`, f, { ...day, limit: '1' }),
          ),
        ),
      }).pipe(
        map(({ trend, overview }) => ({
          ...empty(),
          oee: trend.data.items,
          overview: overview.flatMap((r) => r.data.items),
          truncated: trend.data.hasMore,
          provenance: this.source(trend, ...overview),
        })),
      );
    if (section === 'maintenance')
      return forkJoin({
        trend: forkJoin(
          healthRanges(f.day).map((range) =>
            this.get<Page<Health>>(
              `/maintenance/machines/${encodeURIComponent(f.machine)}/health`,
              f,
              { ...range, limit: '500' },
            ),
          ),
        ),
        machines: forkJoin(
          MACHINES.map((machine) =>
            this.get<Page<Health>>(`/maintenance/machines/${machine}/health`, f, {
              ...day,
              limit: '1',
            }),
          ),
        ),
        repair: this.get<RepairPlan>('/maintenance/repair-plans', f, day),
      }).pipe(
        map(({ trend, machines, repair }) => ({
          ...empty(),
          health: trend.flatMap((r) => r.data.items),
          machines: machines.flatMap((r) => r.data.items),
          repair: repair.data,
          truncated: trend.some((r) => r.data.hasMore) || repair.data.hasMore,
          provenance: this.source(...trend, ...machines, repair),
        })),
      );
    if (section === 'quality')
      return forkJoin({
        defects: this.get<Page<Defect>>('/quality/defect-rates', f, {
          ...day,
          line: f.line,
          limit: '60',
        }),
        bottles: this.get<Page<Bottle>>('/quality/defective-bottles', f, {
          ...day,
          line: f.line,
          limit: '20',
        }),
        trace: this.get<Trace>(`/quality/batches/${encodeURIComponent(f.batch)}/trace`, f).pipe(
          catchError((error) =>
            error instanceof ApiFailure && error.status === 404
              ? of(null)
              : throwError(() => error),
          ),
        ),
      }).pipe(
        map(({ defects, bottles, trace }) => ({
          ...empty(),
          defects: defects.data.items,
          bottles: bottles.data.items,
          trace: trace?.data ?? null,
          truncated: defects.data.hasMore || bottles.data.hasMore,
          provenance: this.source(defects, bottles, ...(trace ? [trace] : [])),
        })),
      );
    return forkJoin({
      inventory: this.get<{ items: Inventory[]; missingMaterials: string[] }>(
        '/supply/inventory',
        f,
        { materials: MATERIALS },
      ),
      forecast: this.get<{ items: Forecast[]; missingDates: string[] }>('/supply/forecast', f, {
        material: f.material,
        fromDate: nextDate(f.day),
        toDate: nextDate(f.day, 3),
      }),
    }).pipe(
      map(({ inventory, forecast }) => ({
        ...empty(),
        inventory: inventory.data.items,
        forecast: forecast.data.items,
        missing: [...inventory.data.missingMaterials, ...forecast.data.missingDates],
        provenance: this.source(inventory, forecast),
      })),
    );
  }
  alerts(section: Section, f: Filters): Observable<AlertSnapshot> {
    const group = section === 'maintenance' ? 'production' : section;
    const targets =
      section === 'production'
        ? [...['MIXER', 'FILLER', 'CAPPER', 'LABELER'].map((type) => `${f.line}-${type}`), f.line]
        : [section === 'supply' ? f.material : section === 'quality' ? f.line : f.machine];
    return forkJoin(
      targets.map((target) =>
        this.get<Page<Alert>>(`/${group}/alerts`, f, { target, day: f.day, limit: '20' }),
      ),
    ).pipe(
      map((responses) => ({
        items: responses
          .flatMap((r) => r.data.items)
          .sort((a, b) => b.ts.localeCompare(a.ts) || a.kind.localeCompare(b.kind)),
        hasMore: responses.some((r) => r.data.hasMore),
        provenance: this.source(...responses),
      })),
    );
  }
}
