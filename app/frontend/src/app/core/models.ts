export type Section = 'production' | 'maintenance' | 'quality' | 'supply';
export type Solution = 'A' | 'B';
export type SourceMode = 'demo' | 'api';
export interface Filters {
  source: SourceMode;
  solution: Solution;
  day: string;
  line: string;
  machine: string;
  material: string;
  batch: string;
}
export interface ApiEnvelope<T> {
  code: string;
  message: string;
  data: T;
  meta: { solution: Solution; source: 'cassandra' | 'mock'; plantTimezone: string };
  timestamp: string;
}
export interface Page<T> {
  items: T[];
  hasMore: boolean;
}
export interface Timed {
  writeTs?: string | null;
  lastEventTs?: string | null;
}
export interface Oee extends Timed {
  line: string;
  minuteTs: string;
  oee: number | null;
  availability: number | null;
  performance: number | null;
  quality: number | null;
}
export interface Alert extends Timed {
  target: string;
  ts: string;
  kind: string;
  br: string;
  severity: string;
  message: string | null;
  value: number | null;
  threshold: number | null;
}
export interface Health extends Timed {
  machineId: string;
  line: string;
  ts: string;
  health: number | null;
  zVibration: number | null;
  zTemp: number | null;
  zCurrent: number | null;
}
export interface Repair {
  rank: number;
  machineId: string;
  line: string;
  risk: number | null;
  healthNow: number | null;
  healthSlope24h: number | null;
  reason: string | null;
  nextStopTs: string | null;
}
export interface RepairPlan {
  day: string;
  planTs: string | null;
  items: Repair[];
  hasMore: boolean;
}
export interface Defect extends Timed {
  line: string;
  minuteTs: string;
  total: number | null;
  defects: number | null;
  defectRate: number | null;
  defectsByType: Record<string, number> | null;
}
export interface Bottle extends Timed {
  bottleId: string;
  batchId: string;
  ts: string;
  result: string;
  score: number | null;
}
export interface Trace extends Timed {
  batchId: string;
  line: string;
  product: string;
  startTs: string;
  endTs: string | null;
  lots: Record<string, string> | null;
  bottlesTotal: number | null;
  defects: number | null;
  defectRate: number | null;
  vibrationAvg: number | null;
  tempAvg: number | null;
  worstMachine: string | null;
}
export interface Inventory extends Timed {
  material: string;
  qtyOnHand: number | null;
  demandNext8h: number | null;
  consumedLastMin: number | null;
  hoursLeft: number | null;
  reorderPoint: number | null;
  leadTimeDays: number | null;
}
export interface Forecast extends Timed {
  material: string;
  forecastDate: string;
  forecastQty: number | null;
  ma7Daily: number | null;
  qtyOnHand: number | null;
  reorderDate: string | null;
  leadTimeDays: number | null;
  generatedTs: string | null;
}
export interface Snapshot {
  oee: Oee[];
  overview: Oee[];
  health: Health[];
  machines: Health[];
  repair: RepairPlan;
  defects: Defect[];
  bottles: Bottle[];
  trace: Trace | null;
  inventory: Inventory[];
  forecast: Forecast[];
  missing: string[];
  truncated: boolean;
  provenance: string;
  fetchedAt: string;
}
export interface AlertSnapshot {
  items: Alert[];
  hasMore: boolean;
  provenance: string;
}
export function emptySnapshot(day = ''): Snapshot {
  return {
    oee: [],
    overview: [],
    health: [],
    machines: [],
    repair: { day, planTs: null, items: [], hasMore: false },
    defects: [],
    bottles: [],
    trace: null,
    inventory: [],
    forecast: [],
    missing: [],
    truncated: false,
    provenance: '',
    fetchedAt: '',
  };
}
export const LINES = ['L1', 'L2', 'L3'];
export const MACHINES = LINES.flatMap((line) =>
  ['MIXER', 'FILLER', 'CAPPER', 'LABELER'].map((type) => `${line}-${type}`),
);
// Demo catalogue until GEN-02 supplies the shared material catalogue. These are query IDs, not a BOM.
export const MATERIALS = ['CAP', 'BOTTLE', 'SYRUP'];
