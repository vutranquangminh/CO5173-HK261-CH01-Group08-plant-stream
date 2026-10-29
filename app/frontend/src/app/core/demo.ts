import {
  Alert,
  AlertSnapshot,
  Filters,
  Health,
  Inventory,
  MACHINES,
  Section,
  Snapshot,
  emptySnapshot,
} from './models';
import { nextDate } from './filters';

export function demoSnapshot(section: Section, f: Filters): Snapshot {
  const data = emptySnapshot(f.day);
  data.provenance = 'Demo fixtures';
  data.fetchedAt = new Date().toISOString();
  if (f.solution === 'B' || f.day !== '2026-10-29') {
    data.missing = ['No fixture for this solution/date. Demo A is fixed to 29 Oct 2026.'];
    return data;
  }
  const time = (minute: number) =>
    new Date(new Date(`${f.day}T09:00:00+07:00`).getTime() + minute * 60000).toISOString();
  const lineIndex = Number(f.line.slice(1)) - 1;
  data.oee = Array.from({ length: 60 }, (_, i) => ({
    line: f.line,
    minuteTs: time(59 - i),
    oee: 0.84 - lineIndex * 0.035 + Math.sin((59 - i) / 7) * 0.025,
    availability: 0.94 - lineIndex * 0.02,
    performance: 0.92,
    quality: 0.988,
    writeTs: time(59),
    lastEventTs: time(59),
  }));
  data.overview = ['L1', 'L2', 'L3'].map((line, i) => ({
    ...data.oee[0],
    line,
    oee: [0.862, 0.824, 0.791][i],
  }));
  data.machines = MACHINES.map((machineId, i): Health => ({
    machineId,
    line: machineId.slice(0, 2),
    ts: time(59),
    health: [96, 94, 72, 91, 98, 90, 88, 95, 93, 86, 92, 97][i],
    zVibration: i === 2 ? 2.1 : 0.4,
    zTemp: 0.3,
    zCurrent: 0.5,
    writeTs: time(59),
  }));
  const chosen = data.machines.find((m) => m.machineId === f.machine)!;
  data.health = Array.from({ length: 24 }, (_, i) => ({
    ...chosen,
    ts: new Date(new Date(`${f.day}T00:00:00+07:00`).getTime() + (23 - i) * 3600000).toISOString(),
    health: Math.min(100, (chosen.health ?? 0) + i / 6),
  }));
  data.repair = {
    day: f.day,
    planTs: time(59),
    hasMore: false,
    items: [
      {
        rank: 1,
        machineId: 'L1-CAPPER',
        line: 'L1',
        risk: 0.78,
        healthNow: 72,
        healthSlope24h: -0.8,
        reason: 'Vibration above baseline; inspect bearing at next planned stop.',
        nextStopTs: `${f.day}T05:00:00Z`,
      },
      {
        rank: 2,
        machineId: 'L3-FILLER',
        line: 'L3',
        risk: 0.42,
        healthNow: 86,
        healthSlope24h: -0.2,
        reason: 'Watch temperature trend during the next shift.',
        nextStopTs: null,
      },
    ],
  };
  data.defects = Array.from({ length: 60 }, (_, i) => ({
    line: f.line,
    minuteTs: time(59 - i),
    total: 600,
    defects: 8 + (i % 5),
    defectRate: (8 + (i % 5)) / 600,
    defectsByType: { MISSING_CAP: 4, UNDER_FILL: 3, LABEL_ERROR: 1 },
    writeTs: time(59),
  }));
  data.bottles = Array.from({ length: 5 }, (_, i) => ({
    bottleId: `BTL-${10382 + i}`,
    batchId: 'BATCH-001',
    ts: time(58 - i),
    result: ['MISSING_CAP', 'UNDER_FILL', 'LABEL_ERROR'][i % 3],
    score: 0.97 - i * 0.01,
  }));
  data.trace =
    f.batch === 'BATCH-001'
      ? {
          batchId: f.batch,
          line: 'L1',
          product: 'Citrus soda · demo',
          startTs: `${f.day}T01:00:00Z`,
          endTs: null,
          lots: { CAP: 'LOT-CAP-1029', SYRUP: 'LOT-SYR-1028', BOTTLE: 'LOT-PET-1029' },
          bottlesTotal: 35640,
          defects: 428,
          defectRate: 0.012,
          vibrationAvg: 0.45,
          tempAvg: 55,
          worstMachine: 'L1-CAPPER',
        }
      : null;
  data.inventory = [
    {
      material: 'CAP',
      qtyOnHand: 10000,
      demandNext8h: 12000,
      consumedLastMin: 20,
      hoursLeft: 6.7,
      reorderPoint: 2000,
      leadTimeDays: 2,
    },
    {
      material: 'BOTTLE',
      qtyOnHand: 48000,
      demandNext8h: 12000,
      consumedLastMin: 20,
      hoursLeft: 32,
      reorderPoint: 10000,
      leadTimeDays: 3,
    },
    {
      material: 'SYRUP',
      qtyOnHand: 3200,
      demandNext8h: 800,
      consumedLastMin: 1.4,
      hoursLeft: 32,
      reorderPoint: 500,
      leadTimeDays: 2,
    },
  ] satisfies Inventory[];
  data.forecast = [1, 2, 3].map((i) => ({
    material: f.material,
    forecastDate: nextDate(f.day, i),
    forecastQty: f.material === 'SYRUP' ? 190 : 1100,
    ma7Daily: f.material === 'SYRUP' ? 190 : 1100,
    qtyOnHand: data.inventory.find((row) => row.material === f.material)?.qtyOnHand ?? null,
    reorderDate: null,
    leadTimeDays: 2,
    generatedTs: time(59),
  }));
  return data;
}

export function demoAlerts(section: Section, f: Filters): AlertSnapshot {
  if (
    f.solution === 'B' ||
    f.day !== '2026-10-29' ||
    (section === 'supply' && f.material !== 'CAP')
  )
    return { items: [], hasMore: false, provenance: 'Demo fixtures' };
  const shared = { ts: '2026-10-29T02:58:00Z', value: null, threshold: null };
  const items: Alert[] =
    section === 'supply'
      ? [
          {
            ...shared,
            target: f.material,
            kind: 'MATERIAL_SHORTAGE',
            br: 'BR7',
            severity: 'WARN',
            message: 'CAP: demo plan reports a shortage of 2,000 caps in the next 8 hours.',
            value: 2000,
            threshold: 12000,
          },
        ]
      : section === 'quality'
        ? [
            {
              ...shared,
              target: f.line,
              kind: 'DEFECT_RATE_HIGH',
              br: 'BR5',
              severity: 'WARN',
              message: 'Demo quality threshold exceeded. Check recent missing-cap results.',
            },
          ]
        : [
            {
              ...shared,
              target: `${f.line}-CAPPER`,
              kind: 'MACHINE_STOP',
              br: 'BR2',
              severity: 'WARN',
              message: 'Capper stopped. Supervisor acknowledgement required.',
            },
            {
              ...shared,
              ts: '2026-10-29T02:42:00Z',
              target: `${f.line}-FILLER`,
              kind: 'MACHINE_STOP',
              br: 'BR2',
              severity: 'INFO',
              message: 'Historical stop recorded. Current resolution is not supplied.',
            },
          ];
  return { items, hasMore: false, provenance: 'Demo fixtures' };
}
