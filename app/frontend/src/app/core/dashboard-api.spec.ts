import { TestBed } from '@angular/core/testing';
import { provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { DashboardApi } from './dashboard-api';
import { FilterStore, healthRanges, plantDay } from './filters';
import { ApiFailure, apiErrorInterceptor } from './error.interceptor';
import { demoAlerts, demoSnapshot } from './demo';
import { Filters, Snapshot } from './models';

describe('Dashboard data contracts', () => {
  let api: DashboardApi;
  let http: HttpTestingController;
  const filters: Filters = {
    source: 'api',
    solution: 'A',
    day: '2026-10-29',
    line: 'L1',
    machine: 'L1-CAPPER',
    material: 'CAP',
    batch: 'BATCH-001',
  };
  const envelope = (data: unknown, solution = 'A') => ({
    code: 'SUCCESS',
    data,
    meta: { source: 'cassandra', solution, plantTimezone: 'Asia/Ho_Chi_Minh' },
    timestamp: '2026-10-29T03:00:00Z',
  });
  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [
        provideHttpClient(withInterceptors([apiErrorInterceptor])),
        provideHttpClientTesting(),
      ],
    });
    api = TestBed.inject(DashboardApi);
    http = TestBed.inject(HttpTestingController);
  });
  afterEach(() => http.verify());

  it('passes A/B and selected entity to every production request without calculating OEE', () => {
    let result: Snapshot | undefined;
    api
      .load('production', { ...filters, solution: 'B', line: 'L2' })
      .subscribe((value) => (result = value));
    const requests = http.match(() => true);
    expect(requests).toHaveLength(4);
    for (const req of requests) {
      expect(req.request.params.get('solution')).toBe('B');
      expect(req.request.params.get('day')).toBe('2026-10-29');
      req.flush(envelope({ items: [{ line: 'L2', oee: 0.42 }], hasMore: false }, 'B'));
    }
    expect(result?.oee[0].oee).toBe(0.42);
    expect(result?.provenance).toBe('Spring API · Cassandra');
  });
  it('requests explicit materials and preserves missing stock/dates', () => {
    let result: Snapshot | undefined;
    api.load('supply', filters).subscribe((value) => (result = value));
    const inventory = http.expectOne((r) => r.url.endsWith('/supply/inventory'));
    expect(inventory.request.params.getAll('materials')).toEqual(['CAP', 'BOTTLE', 'LABEL']);
    inventory.flush(envelope({ items: [], missingMaterials: ['CAP'] }));
    const forecast = http.expectOne((r) => r.url.endsWith('/supply/forecast'));
    expect(forecast.request.params.get('fromDate')).toBe('2026-10-30');
    expect(forecast.request.params.get('toDate')).toBe('2026-11-01');
    forecast.flush(envelope({ items: [], missingDates: ['2026-10-31'] }));
    expect(result?.inventory).toEqual([]);
    expect(result?.missing).toEqual(['CAP', '2026-10-31']);
  });
  it('uses four bounded health windows and point reads for the twelve machines', () => {
    api.load('maintenance', filters).subscribe();
    const requests = http.match(() => true);
    expect(requests).toHaveLength(17);
    const ranged = requests.filter((r) => r.request.params.has('from'));
    expect(ranged).toHaveLength(4);
    ranged.forEach((r) => {
      expect(r.request.params.get('limit')).toBe('500');
    });
    requests.forEach((r) =>
      r.flush(
        envelope(
          r.request.url.endsWith('/repair-plans')
            ? { day: filters.day, planTs: null, items: [], hasMore: false }
            : { items: [], hasMore: false },
        ),
      ),
    );
  });
  it('reports real API failure without substituting a demo snapshot', () => {
    let failure: ApiFailure | undefined;
    let next = false;
    api
      .load('supply', filters)
      .subscribe({ next: () => (next = true), error: (error) => (failure = error) });
    const requests = http.match(() => true);
    requests[0].flush({ message: 'Database down' }, { status: 503, statusText: 'Unavailable' });
    expect(next).toBe(false);
    expect(failure?.status).toBe(503);
    expect(failure?.message).toContain('No demo data');
  });
  it('requests machine and line partitions so production includes line stalls', () => {
    let count = 0;
    api.alerts('production', filters).subscribe((value) => {
      count = value.items.length;
      expect(value.hasMore).toBe(true);
    });
    const requests = http.match(() => true);
    expect(requests).toHaveLength(5);
    expect(requests.map((r) => r.request.params.get('target'))).toEqual([
      'L1-MIXER',
      'L1-FILLER',
      'L1-CAPPER',
      'L1-LABELER',
      'L1',
    ]);
    requests.forEach((r) =>
      r.flush(
        envelope({
          items: [
            {
              target: r.request.params.get('target'),
              ts: '2026-10-29T03:00:00Z',
              kind: 'MACHINE_STOP',
            },
          ],
          hasMore: true,
        }),
      ),
    );
    expect(count).toBe(5);
  });
  it('treats trace 404 as missing while preserving the quality results', () => {
    let result: Snapshot | undefined;
    api.load('quality', filters).subscribe((value) => (result = value));
    const requests = http.match(() => true);
    requests.forEach((r) =>
      r.request.url.includes('/batches/')
        ? r.flush({}, { status: 404, statusText: 'Not found' })
        : r.flush(envelope({ items: [], hasMore: false })),
    );
    expect(result?.trace).toBeNull();
    expect(result?.defects).toEqual([]);
  });
});

describe('Fixture and plant-time semantics', () => {
  const filters: Filters = {
    source: 'demo',
    solution: 'A',
    day: '2026-10-29',
    line: 'L1',
    machine: 'L1-CAPPER',
    material: 'CAP',
    batch: 'BATCH-001',
  };
  it('uses the plant day when UTC is still on the preceding date', () =>
    expect(plantDay(new Date('2026-10-28T18:00:00Z'))).toBe('2026-10-29'));
  it('splits a complete plant day into adjacent bounded ranges', () => {
    const ranges = healthRanges('2026-10-29');
    expect(ranges).toHaveLength(4);
    expect(ranges[0].from).toBe('2026-10-29T00:00:00+07:00');
    expect(ranges[3].to).toBe('2026-10-30T00:00:00+07:00');
    expect(ranges[0].to).toBe(ranges[1].from);
  });
  it('does not copy demo A values into B or an unrelated date', () => {
    expect(demoSnapshot('production', filters).oee).toHaveLength(60);
    expect(demoSnapshot('production', { ...filters, solution: 'B' }).oee).toEqual([]);
    expect(demoSnapshot('supply', { ...filters, day: '2026-10-30' }).inventory).toEqual([]);
  });
  it('keeps all demo health scores within 0..100', () => {
    for (const machine of ['L1-MIXER', 'L1-CAPPER', 'L2-MIXER'])
      expect(
        demoSnapshot('maintenance', { ...filters, machine }).health.every(
          (row) => row.health !== null && row.health >= 0 && row.health <= 100,
        ),
      ).toBe(true);
  });
  it('does not reuse a CAP shortage alert for another material', () =>
    expect(demoAlerts('supply', { ...filters, material: 'BOTTLE' }).items).toEqual([]));
  it('updates source and solution atomically without losing other filters', () => {
    TestBed.configureTestingModule({});
    const store = TestBed.inject(FilterStore);
    store.update({ source: 'api', solution: 'B' });
    expect(store.values()).toMatchObject({ source: 'api', solution: 'B', line: 'L1' });
  });
});
