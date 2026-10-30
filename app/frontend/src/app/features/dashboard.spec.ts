import { Component, input } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { ActivatedRoute } from '@angular/router';
import { BehaviorSubject } from 'rxjs';
import { Dashboard } from './dashboard';
import { Chart } from '../shared/chart';
import { FilterStore } from '../core/filters';
import { apiErrorInterceptor } from '../core/error.interceptor';
import { Section } from '../core/models';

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
