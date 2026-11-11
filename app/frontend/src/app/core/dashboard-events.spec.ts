import { TestBed } from '@angular/core/testing';
import { DashboardEvents, EVENT_SOURCE, LiveState } from './dashboard-events';
import { Filters, emptySnapshot } from './models';

class Source {
  closed = false;
  onerror: (() => void) | null = null;
  handlers = new Map<string, (event: MessageEvent) => void>();
  addEventListener(name: string, handler: (event: MessageEvent) => void) { this.handlers.set(name, handler); }
  close() { this.closed = true; }
  emit(name: string, data: unknown) { this.handlers.get(name)?.({data: JSON.stringify(data)} as MessageEvent); }
}
describe('Dashboard SSE transport', () => {
  const filters: Filters = {source:'api', solution:'A', day:'2026-11-09', line:'L1', machine:'L1-CAPPER', material:'CAP', batch:'BATCH-001'};
  let sources: Source[], urls: string[];
  beforeEach(() => {
    sources=[]; urls=[];
    TestBed.configureTestingModule({providers:[{provide:EVENT_SOURCE,useValue:(url:string)=>{
      const source=new Source(); sources.push(source); urls.push(url); return source;
    }}]});
  });
  const envelope = (qty: number, solution='A') => ({code:'SUCCESS',meta:{source:'cassandra',solution},timestamp:'2026-11-09T12:00:00Z',
    data:{snapshot:{...emptySnapshot(), inventory:[{material:'CAP',qtyOnHand:qty}]},alerts:{items:[],hasMore:false}}});
  it('receives consecutive pushed snapshots on one connection and closes on unsubscribe', () => {
    const states:LiveState[]=[];
    const sub=TestBed.inject(DashboardEvents).watch('supply',filters).subscribe(s=>states.push(s));
    expect(urls).toHaveLength(1);
    expect(new URL(urls[0],'http://localhost').searchParams.get('solution')).toBe('A');
    sources[0].emit('dashboard',envelope(100)); sources[0].emit('dashboard',envelope(90));
    expect(states.at(-1)?.data.inventory[0].qtyOnHand).toBe(90);
    expect(states.at(-1)?.connection).toBe('live');
    expect(states.at(-1)?.data.provenance).toBe('Spring SSE · Cassandra');
    sub.unsubscribe(); expect(sources[0].closed).toBe(true);
  });
  it('retains real data during reconnect and recovers on the same EventSource', () => {
    const states:LiveState[]=[];
    const sub=TestBed.inject(DashboardEvents).watch('supply',filters).subscribe(s=>states.push(s));
    sources[0].emit('dashboard',envelope(100)); sources[0].onerror?.();
    expect(states.at(-1)?.connection).toBe('reconnecting');
    expect(states.at(-1)?.data.inventory[0].qtyOnHand).toBe(100);
    sources[0].emit('stream-error',{message:'Data unavailable'});
    expect(states.at(-1)?.error).toBe('Data unavailable');
    sources[0].emit('dashboard',envelope(80));
    expect(states.at(-1)?.error).toBe(''); expect(sources).toHaveLength(1);
    sub.unsubscribe();
  });
  it('rejects a response for a different solution and closes the stream', () => {
    const failed=vi.fn();
    TestBed.inject(DashboardEvents).watch('supply',filters).subscribe({error:failed});
    sources[0].emit('dashboard',envelope(100,'B'));
    expect(failed).toHaveBeenCalledOnce(); expect(sources[0].closed).toBe(true);
  });
});
