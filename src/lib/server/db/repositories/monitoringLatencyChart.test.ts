import { afterAll, beforeAll, describe, expect, it } from "vitest";
import Knex from "knex";
import type { Knex as KnexType } from "knex";
import { IsReading } from "$lib/clientTools";
import type { MonitorValueDisplay } from "$lib/server/types/db";
import { MonitoringRepository } from "./monitoring.js";

// The latency chart aggregates in SQL (getLatencyByInterval) instead of fetching every raw
// row. This checks it against the previous in-app aggregation, kept here verbatim, for each
// chart range, with null, zero and negative latencies and a gap in the data.

const NOW = 1767225600 + 17 * 60; // a minute start that is not interval aligned
const RANGES = [
  { minutes: 60, avgInterval: 1 },
  { minutes: 360, avgInterval: 10 },
  { minutes: 1440, avgInterval: 30 },
  { minutes: 10080, avgInterval: 180 },
  { minutes: 43200, avgInterval: 720 },
];

let knex: KnexType;
let repo: MonitoringRepository;

/** The upstream route's in-app aggregation (v4.3.11). A value with a unit counts 0 and less, and keeps its fraction. */
function previous(
  rawData: Array<{ timestamp: number; latency: number | null }>,
  startTimestamp: number,
  now: number,
  intervalSeconds: number,
  display: MonitorValueDisplay | null,
) {
  const out = [];
  let bucketStart = startTimestamp;
  while (bucketStart < now) {
    const bucketEnd = bucketStart + intervalSeconds;
    const bucketData = rawData.filter((d) => d.timestamp >= bucketStart && d.timestamp < bucketEnd);
    const valid = bucketData.map((d) => d.latency).filter((latency) => IsReading(latency, display));
    let avgLatency: number | null = null;
    let minLatency: number | null = null;
    let maxLatency: number | null = null;
    if (valid.length > 0) {
      const mean = valid.reduce((sum, l) => sum + l, 0) / valid.length;
      avgLatency = display?.unit === undefined ? Math.round(mean) : mean;
      minLatency = Math.min(...valid);
      maxLatency = Math.max(...valid);
    }
    out.push({ timestamp: bucketStart + Math.floor(intervalSeconds / 2), avgLatency, minLatency, maxLatency });
    bucketStart = bucketEnd;
  }
  return out;
}

/** What the route now builds from getLatencyByInterval. */
async function current(
  tag: string,
  startTimestamp: number,
  now: number,
  intervalSeconds: number,
  display: MonitorValueDisplay | null,
) {
  const isTime = display?.unit === undefined;
  const rows = await repo.getLatencyByInterval(tag, startTimestamp, now, intervalSeconds, isTime);
  const byInterval = new Map(rows.map((r) => [r.idx, r]));
  const out = [];
  for (let idx = 0, bucketStart = startTimestamp; bucketStart < now; idx++, bucketStart += intervalSeconds) {
    const row = byInterval.get(idx);
    out.push({
      timestamp: bucketStart + Math.floor(intervalSeconds / 2),
      avgLatency: row ? (isTime ? Math.round(row.avgLatency) : row.avgLatency) : null,
      minLatency: row ? row.minLatency : null,
      maxLatency: row ? row.maxLatency : null,
    });
  }
  return out;
}

beforeAll(async () => {
  knex = Knex({ client: "better-sqlite3", connection: { filename: ":memory:" }, useNullAsDefault: true });
  await knex.schema.createTable("monitoring_data", (t) => {
    t.string("monitor_tag", 255).notNullable();
    t.integer("timestamp").notNullable();
    t.text("status");
    t.float("latency");
    t.text("type");
    t.primary(["monitor_tag", "timestamp"]);
  });
  const rows = [];
  for (let i = 1; i <= 43200 + 600; i++) {
    const ts = NOW - i * 60;
    if (i > 5000 && i < 9000) continue; // a gap
    const latency = i % 13 === 0 ? null : i % 17 === 0 ? 0 : i % 29 === 0 ? -5 : 20 + ((i * 37) % 900) + 0.25;
    rows.push({ monitor_tag: "m", timestamp: ts, status: "UP", latency, type: "REALTIME" });
  }
  for (let i = 0; i < rows.length; i += 500) await knex("monitoring_data").insert(rows.slice(i, i + 500));
  repo = new MonitoringRepository(knex);
});

afterAll(async () => {
  await knex.destroy();
});

describe("latency chart aggregation", () => {
  for (const r of RANGES) {
    it(`matches the previous in-app aggregation over ${r.minutes} minutes`, async () => {
      const start = NOW - r.minutes * 60;
      const raw = await repo.getMonitoringData("m", start, NOW);
      const want = previous(raw as never, start, NOW, r.avgInterval * 60, null);
      const got = await current("m", start, NOW, r.avgInterval * 60, null);
      expect(got).toEqual(want);
      // The gap (5000-9000 minutes back) leaves whole intervals empty only in the 7 and 30 day ranges.
      // (At 1 minute intervals a single null or zero sample already leaves one empty.)
      if (r.avgInterval > 1) expect(got.some((p) => p.avgLatency === null)).toBe(r.minutes >= 10080);
    });

    it(`counts zero and negative values with a unit over ${r.minutes} minutes`, async () => {
      const start = NOW - r.minutes * 60;
      const display = { unit: "°C" };
      const raw = await repo.getMonitoringData("m", start, NOW);
      const want = previous(raw as never, start, NOW, r.avgInterval * 60, display);
      const got = await current("m", start, NOW, r.avgInterval * 60, display);
      expect(got.length).toBe(want.length);
      for (const [i, point] of got.entries()) {
        expect({ ...point, avgLatency: null }).toEqual({ ...want[i], avgLatency: null });
        if (want[i].avgLatency === null) expect(point.avgLatency).toBeNull();
        else expect(point.avgLatency).toBeCloseTo(want[i].avgLatency as number, 6);
      }
      expect(got.some((p) => p.minLatency === -5)).toBe(true);
    });
  }
});
