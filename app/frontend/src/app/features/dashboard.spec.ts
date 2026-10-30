import { Component, input } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { ActivatedRoute } from '@angular/router';
import { BehaviorSubject, of } from 'rxjs';
import { Dashboard } from './dashboard';
import { Chart } from '../shared/chart';
import { FilterStore } from '../core/filters';
import { apiErrorInterceptor } from '../core/error.interceptor';
import { Section, emptySnapshot } from '../core/models';
import { DashboardApi } from '../core/dashboard-api';

@Component({
  selector: 'app-chart',
  template: '<div role="img" [attr.aria-label]="label()"></div>',
})
class ChartStub {
  readonly options = input<unknown>();
  readonly label = input<string>();
}

describe('Dashboard user states', () => {
  const route = new BehaviorSubject({ section: 'production' as Section });
  beforeEach(async () => {
    route.next({ section: 'production' });
    Object.defineProperty(document, 'hidden', { value: false, configurable: true });
    TestBed.configureTestingModule({
      imports: [Dashboard],
      providers: [
        provideHttpClient(withInterceptors([apiErrorInterceptor])),
        provideHttpClientTesting(),
        { provide: ActivatedRoute, useValue: { data: route } },
      ],
    });
    TestBed.overrideComponent(Dashboard, {
      remove: { imports: [Chart] },
      add: { imports: [ChartStub] },
    });
    await TestBed.compileComponents();
    TestBed.inject(FilterStore).update({ source: 'demo', day: '2026-10-29' });
  });
  it.each([
    ['production', 'Production overview', 'OEE trend'],
    ['maintenance', 'Maintenance intelligence', 'Machine health map'],
    ['quality', 'Quality & traceability', 'Batch traceability'],
    ['supply', 'Material planning', 'Material inventory'],
  ] as const)(
    'renders the %s stakeholder page with labelled fixtures',
    async (section, heading, content) => {
      route.next({ section });
      const fixture = TestBed.createComponent(Dashboard);
      await fixture.whenStable();
      fixture.detectChanges();
      const text = fixture.nativeElement.textContent;
      expect(text).toContain(heading);
      expect(text).toContain(content);
      expect(text).toContain('Demo fixtures');
      expect(fixture.nativeElement.querySelector('h1').textContent).toBe(heading);
      fixture.destroy();
    },
  );
  it('clears data on solution changes and shows unknown values rather than zero', async () => {
    const fixture = TestBed.createComponent(Dashboard);
    await fixture.whenStable();
    TestBed.inject(FilterStore).update({ solution: 'B' });
    await fixture.whenStable();
    fixture.detectChanges();
    expect(fixture.nativeElement.textContent).toContain('No results for this selection');
    expect(fixture.nativeElement.textContent).not.toContain('86.2%');
    expect(fixture.nativeElement.textContent).toContain('—');
    fixture.destroy();
  });
  it('shows batch-not-found without substituting another batch', async () => {
    route.next({ section: 'quality' });
    TestBed.inject(FilterStore).update({ batch: 'UNKNOWN' });
    const fixture = TestBed.createComponent(Dashboard);
    await fixture.whenStable();
    fixture.detectChanges();
    expect(fixture.nativeElement.textContent).toContain('No batch record found for UNKNOWN');
    fixture.destroy();
  });
  it.each(['repair', 'trace', 'overview'] as const)(
    'given only %s data, when rendering its page, then no global empty banner appears',
    async (kind) => {
      const snapshot = emptySnapshot('2026-10-29');
      const section =
        kind === 'repair' ? 'maintenance' : kind === 'trace' ? 'quality' : 'production';
      if (kind === 'repair')
        snapshot.repair.items = [
          {
            rank: 1,
            machineId: 'L1-LABELER',
            line: 'L1',
            risk: 80,
            healthNow: 60,
            healthSlope24h: -2,
            reason: 'Inspect',
            nextStopTs: null,
          },
        ];
      if (kind === 'trace')
        snapshot.trace = {
          batchId: 'BATCH-REVIEW',
          line: 'L1',
          product: 'WATER',
          startTs: '2026-10-29T00:00:00+07:00',
          endTs: null,
          lots: {},
          bottlesTotal: 100,
          defects: 1,
          defectRate: 0.01,
          vibrationAvg: null,
          tempAvg: null,
          worstMachine: null,
        };
      if (kind === 'overview')
        snapshot.overview = [
          {
            line: 'L1',
            minuteTs: '2026-10-29T00:00:00+07:00',
            oee: 0.8,
            availability: 0.9,
            performance: 0.9,
            quality: 0.99,
          },
        ];
      const api = TestBed.inject(DashboardApi);
      vi.spyOn(api, 'load').mockReturnValue(of(snapshot));
      vi.spyOn(api, 'alerts').mockReturnValue(
        of({ items: [], hasMore: false, provenance: 'test' }),
      );
      route.next({ section });
      TestBed.inject(FilterStore).update({ source: 'api' });
      const fixture = TestBed.createComponent(Dashboard);
      await fixture.whenStable();
      fixture.detectChanges();
      expect(fixture.componentInstance.allEmpty()).toBe(false);
      expect(fixture.nativeElement.textContent).not.toContain('No results for this selection');
      if (kind === 'trace') expect(fixture.nativeElement.textContent).toContain('BATCH-REVIEW');
      if (kind === 'repair') expect(fixture.nativeElement.textContent).toContain('Inspect');
      fixture.destroy();
    },
  );
  it('cancels old source requests on A/B changes and on destroy', async () => {
    TestBed.inject(FilterStore).update({ source: 'api' });
    const fixture = TestBed.createComponent(Dashboard);
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 15));
    const http = TestBed.inject(HttpTestingController);
    const old = http.match(() => true);
    expect(old.length).toBeGreaterThanOrEqual(4);
    TestBed.inject(FilterStore).update({ solution: 'B' });
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 15));
    expect(old.every((request) => request.cancelled)).toBe(true);
    const current = http.match(() => true);
    expect(current.length).toBeGreaterThanOrEqual(4);
    expect(current.every((request) => request.request.params.get('solution') === 'B')).toBe(true);
    fixture.destroy();
    expect(current.every((request) => request.cancelled)).toBe(true);
    http.verify();
  });
  it('renders an API outage as an error instead of showing demo metrics', async () => {
    TestBed.inject(FilterStore).update({ source: 'api' });
    const fixture = TestBed.createComponent(Dashboard);
    fixture.detectChanges();
    await new Promise((resolve) => setTimeout(resolve, 15));
    const http = TestBed.inject(HttpTestingController);
    const requests = http.match(() => true);
    requests
      .filter((request) => !request.cancelled)
      .forEach((request) => {
        if (!request.cancelled)
          request.flush({ message: 'Unavailable' }, { status: 503, statusText: 'Unavailable' });
      });
    await fixture.whenStable();
    fixture.detectChanges();
    expect(fixture.nativeElement.textContent).toContain('Dashboard data unavailable');
    expect(fixture.nativeElement.textContent).not.toContain('86.2%');
    fixture.destroy();
    http.verify();
  });
});
