import { Component, computed, inject, signal } from '@angular/core';
import { ActivatedRoute } from '@angular/router';
import { DatePipe } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { toObservable, toSignal } from '@angular/core/rxjs-interop';
import {
  catchError,
  combineLatest,
  distinctUntilChanged,
  exhaustMap,
  fromEvent,
  map,
  of,
  startWith,
  switchMap,
  timer,
} from 'rxjs';
import { ButtonModule } from 'primeng/button';
import { FilterStore, plantDay } from '../core/filters';
import { DashboardApi } from '../core/dashboard-api';
import { demoAlerts, demoSnapshot } from '../core/demo';
import {
  AlertSnapshot,
  Defect,
  Health,
  Oee,
  LINES,
  MACHINES,
  MATERIALS,
  Section,
  Snapshot,
  emptySnapshot,
} from '../core/models';
import { Chart } from '../shared/chart';
import { trend, bars } from '../shared/chart-options';

interface DataState {
  loading: boolean;
  data: Snapshot;
  error: string;
}
interface AlertsState {
  data: AlertSnapshot;
  error: string;
}
@Component({
  selector: 'app-dashboard',
  imports: [FormsModule, DatePipe, ButtonModule, Chart],
  templateUrl: './dashboard.html',
  styleUrl: './dashboard.scss',
})
export class Dashboard {
  readonly filters = inject(FilterStore);
  private readonly api = inject(DashboardApi);
  private readonly route = inject(ActivatedRoute);
  private readonly routeData = toSignal(this.route.data, {
    initialValue: { section: 'production' },
  });
  readonly section = computed(() => this.routeData()['section'] as Section);
  readonly refresh = signal(0);
  readonly lines = LINES;
  readonly machines = MACHINES;
  readonly materials = MATERIALS;
  traceDraft = this.filters.values().batch;
  readonly context = computed(() => ({
    section: this.section(),
    filters: this.filters.values(),
    refresh: this.refresh(),
  }));
  readonly state = toSignal(
    toObservable(this.context).pipe(
      switchMap(({ section, filters }) =>
        (filters.source === 'demo'
          ? of(demoSnapshot(section, filters))
          : this.api.load(section, filters)
        ).pipe(
          map((data) => ({ loading: false, data, error: '' })),
          catchError((error) =>
            of({
              loading: false,
              data: emptySnapshot(filters.day),
              error: error.message || 'Unable to load dashboard.',
            }),
          ),
          startWith({ loading: true, data: emptySnapshot(filters.day), error: '' }),
        ),
      ),
    ),
    { initialValue: { loading: true, data: emptySnapshot(), error: '' } as DataState },
  );
  private readonly visible = fromEvent(document, 'visibilitychange').pipe(
    startWith(null),
    map(() => !document.hidden),
    distinctUntilChanged(),
  );
  readonly alertState = toSignal(
    combineLatest([toObservable(this.context), this.visible]).pipe(
      switchMap(([{ section, filters }, visible]) => {
        const cleared: AlertsState = {
          data: { items: [], hasMore: false, provenance: '' },
          error: '',
        };
        if (!visible) return of(cleared);
        if (filters.source === 'demo') return of({ data: demoAlerts(section, filters), error: '' });
        return timer(0, 2000).pipe(
          exhaustMap(() =>
            this.api.alerts(section, filters).pipe(
              map((data) => ({ data, error: '' })),
              catchError((error) =>
                of({ ...cleared, error: error.message || 'Alerts unavailable.' }),
              ),
            ),
          ),
          startWith(cleared),
        );
      }),
    ),
    {
      initialValue: {
        data: { items: [], hasMore: false, provenance: '' },
        error: '',
      } as AlertsState,
    },
  );
  readonly info = computed(
    () =>
      ({
        production: {
          title: 'Production overview',
          eyebrow: 'PRODUCTION MANAGER',
          description: 'Understand line performance. Act on the stops that matter.',
          br: 'BR 01 / 02',
        },
        maintenance: {
          title: 'Maintenance intelligence',
          eyebrow: 'MAINTENANCE ENGINEER',
          description: 'See machine health. Prioritize the next intervention.',
          br: 'BR 03 / 04',
        },
        quality: {
          title: 'Quality & traceability',
          eyebrow: 'QUALITY ASSURANCE',
          description: 'Spot defects. Follow every batch back to its source.',
          br: 'BR 05 / 06',
        },
        supply: {
          title: 'Material planning',
          eyebrow: 'SUPPLY PLANNER',
          description: 'Track available stock and the demand ahead.',
          br: 'BR 07 / 08',
        },
      })[this.section()],
  );
  readonly data = computed(() => this.state().data);
  readonly current = computed<Oee | undefined>(() => this.data().oee[0]);
  readonly latestHealth = computed<Health | undefined>(
    () => [...this.data().health].sort((a, b) => b.ts.localeCompare(a.ts))[0],
  );
  readonly latestDefect = computed<Defect | undefined>(() => this.data().defects[0]);
  readonly selectedInventory = computed(() =>
    this.data().inventory.find((i) => i.material === this.filters.values().material),
  );
  readonly chart = computed(() =>
    this.section() === 'production'
      ? trend(
          this.data().oee.map((i) => ({ time: i.minuteTs, value: i.oee })),
          'OEE',
          '#087e73',
          true,
        )
      : this.section() === 'maintenance'
        ? trend(
            this.data().health.map((i) => ({ time: i.ts, value: i.health })),
            'Health score',
          )
        : this.section() === 'quality'
          ? trend(
              this.data().defects.map((i) => ({ time: i.minuteTs, value: i.defectRate })),
              'Defect rate',
              '#d58b43',
              true,
            )
          : bars(
              this.data().forecast.map((i) => i.forecastDate.slice(5)),
              this.data().forecast.map((i) => i.forecastQty),
              'Forecast demand',
            ),
  );
  readonly defectChart = computed(() => {
    const values = this.latestDefect()?.defectsByType ?? {};
    return bars(
      Object.keys(values).map((s) => s.replaceAll('_', ' ')),
      Object.values(values),
      'Defects',
    );
  });
  readonly chartHasData = computed(() =>
    this.section() === 'production'
      ? this.data().oee.length > 0
      : this.section() === 'maintenance'
        ? this.data().health.length > 0
        : this.section() === 'quality'
          ? this.data().defects.length > 0
          : this.data().forecast.length > 0,
  );
  readonly chartTitle = computed(
    () =>
      ({
        production: 'OEE trend',
        maintenance: 'Machine health trend',
        quality: 'Defect rate trend',
        supply: 'Three-day consumption forecast',
      })[this.section()],
  );
  readonly allEmpty = computed(() => {
    const data = this.data();
    switch (this.section()) {
      case 'production':
        return !data.oee.length && !data.overview.length;
      case 'maintenance':
        return !data.health.length && !data.machines.length && !data.repair.items.length;
      case 'quality':
        return !data.defects.length && !data.bottles.length && !data.trace;
      case 'supply':
        return !data.inventory.length && !data.forecast.length;
    }
  });
  readonly lotEntries = computed(() => Object.entries(this.data().trace?.lots ?? {}));
  readonly provenance = computed(
    () =>
      this.data().provenance ||
      this.alertState().data.provenance ||
      (this.filters.values().source === 'demo' ? 'Demo fixtures' : 'Spring API'),
  );
  readonly latestWrite = computed(() => {
    const records = [
      ...this.data().oee,
      ...this.data().health,
      ...this.data().defects,
      ...this.data().inventory,
      ...this.data().forecast,
    ];
    return (
      records
        .map((r) => r.writeTs)
        .filter((s): s is string => !!s)
        .sort()
        .at(-1) ?? null
    );
  });
  readonly percent = (value: number | null | undefined) =>
    value == null ? '—' : `${(value * 100).toFixed(1)}%`;
  readonly number = (value: number | null | undefined, digits = 0) =>
    value == null ? '—' : value.toLocaleString('en-GB', { maximumFractionDigits: digits });
  today() {
    this.filters.update({ day: plantDay() });
  }
  reload() {
    this.refresh.update((value) => value + 1);
  }
  lineOee(line: string) {
    return this.data().overview.find((row) => row.line === line)?.oee;
  }
  trace() {
    if (this.traceDraft.trim()) this.filters.update({ batch: this.traceDraft.trim() });
  }
  machineHealth(id: string) {
    return this.data().machines.find((m) => m.machineId === id)?.health;
  }
  healthClass(value: number | null | undefined) {
    return value == null ? 'unknown' : value < 75 ? 'watch' : value < 90 ? 'fair' : 'good';
  }
}
