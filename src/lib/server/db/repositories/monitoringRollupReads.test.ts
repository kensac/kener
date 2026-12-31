import { afterEach, beforeEach, describe, expect, it } from "vitest";
import Knex from "knex";
import type { Knex as KnexType } from "knex";
import { MonitoringRepository } from "./monitoring.js";
import {
  bucketStart,
  rebuildAllBucketsForTag,
  ROLLUP_BACKFILL_STATE_KEY,
  verifyBucketsForTag,
  windowFitsBuckets,
} from "./monitoringBuckets.js";
import { UptimeCalculator } from "$lib/server/tool";

// The status page bars read monitoring_data_bucket once the backfill is done.
// Every test here asks the same question of the raw path and the rollup path and
// requires the same answer, because switching the read must not change a
// published number.

const DAY = 86400;
const T0 = 1767225600; // 2026-01-01T00:00:00Z
const TAGS = ["alpha", "beta", "gamma"];

let knex: KnexType;
let repo: MonitoringRepository;

async function createSchema() {
  await knex.schema.createTable("monitoring_data", (t) => {
    t.string("monitor_tag", 255).notNullable();
    t.integer("timestamp").notNullable();
    t.text("status");
    t.float("latency");
    t.text("type");
    t.text("raw_status");
    t.text("error_message");
    t.primary(["monitor_tag", "timestamp"]);
  });
  await knex.schema.createTable("monitoring_data_bucket", (t) => {
    t.string("monitor_tag", 255).notNullable();
    t.integer("bucket_ts").notNullable();
    t.integer("count_of_up").notNullable().defaultTo(0);
    t.integer("count_of_down").notNullable().defaultTo(0);
    t.integer("count_of_degraded").notNullable().defaultTo(0);
    t.integer("count_of_maintenance").notNullable().defaultTo(0);
    t.double("latency_sum").notNullable().defaultTo(0);
    t.integer("latency_count").notNullable().defaultTo(0);
    t.double("max_latency");
    t.double("min_latency");
    t.primary(["monitor_tag", "bucket_ts"]);
  });
  await knex.schema.createTable("site_data", (t) => {
    t.string("key").primary();
    t.text("value");
    t.string("data_type");
  });
}

/** Four days of per-minute rows per tag with mixed statuses, some null latency and a gap. */
async function seed() {
  const statuses = ["UP", "UP", "UP", "DOWN", "DEGRADED", "UP", "MAINTENANCE"];
  for (const [n, tag] of TAGS.entries()) {
    const rows = [];
    for (let i = 0; i < 4 * 1440; i++) {
      if (tag === "beta" && i >= 1000 && i < 1300) continue; // a five hour gap
      rows.push({
        monitor_tag: tag,
        timestamp: T0 - DAY + i * 60,
        status: statuses[(i + n) % statuses.length],
        latency: i % 11 === 0 ? null : 50 + ((i * 7 + n * 13) % 400),
        type: "REALTIME",
      });
    }
    for (let i = 0; i < rows.length; i += 400) await knex("monitoring_data").insert(rows.slice(i, i + 400));
  }
  for (const tag of TAGS) {
    await knex.transaction((trx) => rebuildAllBucketsForTag(trx, tag));
  }
}

async function markBackfill(done: boolean) {
  await knex("site_data")
    .insert({
      key: ROLLUP_BACKFILL_STATE_KEY,
      value: JSON.stringify({ done, completedTags: done ? TAGS : [] }),
      data_type: "object",
    })
    .onConflict("key")
    .merge();
}

/** A raw-only view of the same repository, for the reference answers. */
async function raw<T>(fn: () => Promise<T>): Promise<T> {
  process.env.KENER_ROLLUP_READS = "false";
  try {
    return await fn();
  } finally {
    delete process.env.KENER_ROLLUP_READS;
  }
}

const round = <T extends { avgLatency: number }>(rows: T[]) =>
  rows.map((r) => ({ ...r, avgLatency: Math.round(Number(r.avgLatency) * 1e6) / 1e6 }));

beforeEach(async () => {
  knex = Knex({ client: "better-sqlite3", connection: { filename: ":memory:" }, useNullAsDefault: true });
  await createSchema();
  await seed();
  repo = new MonitoringRepository(knex);
});

afterEach(async () => {
  delete process.env.KENER_ROLLUP_READS;
  await knex.destroy();
});

describe("windowFitsBuckets", () => {
  it("accepts bucket aligned windows and rejects the rest", () => {
    expect(windowFitsBuckets(T0, DAY)).toBe(true);
    expect(windowFitsBuckets(T0 + 5.5 * 3600, DAY)).toBe(true);
    expect(windowFitsBuckets(T0 + 60, DAY)).toBe(false);
    expect(windowFitsBuckets(T0, 600)).toBe(false);
    expect(windowFitsBuckets(T0, 0)).toBe(false);
  });
});

describe("bars from the rollup", () => {
  // Viewer midnights for UTC, UTC-4, UTC+5:30, UTC+12:45 and UTC-9:30.
  const offsets = [0, -4 * 3600, 5.5 * 3600, 12.75 * 3600, -9.5 * 3600];

  for (const offset of offsets) {
    it(`grouped counts match the raw rows at UTC${offset >= 0 ? "+" : ""}${offset / 3600}`, async () => {
      await markBackfill(true);
      const start = T0 - DAY - offset;
      const want = await raw(() => repo.getStatusCountsByIntervalGroupedByMonitor(TAGS, start, DAY, 4));
      const got = await repo.getStatusCountsByIntervalGroupedByMonitor(TAGS, start, DAY, 4);
      expect(want.length).toBeGreaterThan(0);
      expect(round(got)).toEqual(round(want));
    });

    it(`single monitor counts match the raw rows at UTC${offset >= 0 ? "+" : ""}${offset / 3600}`, async () => {
      await markBackfill(true);
      const start = T0 - DAY - offset;
      const want = await raw(() => repo.getStatusCountsByInterval("beta", start, DAY, 4));
      const got = await repo.getStatusCountsByInterval("beta", start, DAY, 4);
      expect(round(got)).toEqual(round(want));
    });
  }

  it("reads the rollup once the backfill is done", async () => {
    await markBackfill(true);
    // Corrupt one bucket: only the rollup path can see it.
    await knex("monitoring_data_bucket")
      .where({ monitor_tag: "alpha" })
      .orderBy("bucket_ts")
      .limit(1)
      .update({ count_of_up: 99999 });
    const rows = await repo.getStatusCountsByIntervalGroupedByMonitor(["alpha"], T0 - DAY, DAY, 4);
    expect(rows[0].countOfUp).toBeGreaterThan(99999);
  });

  it("stays on the raw rows until the backfill is done", async () => {
    await markBackfill(false);
    await knex("monitoring_data_bucket").update({ count_of_up: 99999 });
    const rows = await repo.getStatusCountsByIntervalGroupedByMonitor(["alpha"], T0 - DAY, DAY, 4);
    expect(rows[0].countOfUp).toBeLessThan(99999);
  });

  it("stays on the raw rows for an unaligned window", async () => {
    await markBackfill(true);
    await knex("monitoring_data_bucket").update({ count_of_up: 99999 });
    const rows = await repo.getStatusCountsByIntervalGroupedByMonitor(["alpha"], T0 - DAY + 60, DAY, 3);
    expect(rows[0].countOfUp).toBeLessThan(99999);
  });

  it("stays on the raw rows when KENER_ROLLUP_READS=false", async () => {
    await markBackfill(true);
    await knex("monitoring_data_bucket").update({ count_of_up: 99999 });
    const rows = await raw(() => repo.getStatusCountsByIntervalGroupedByMonitor(["alpha"], T0 - DAY, DAY, 4));
    expect(rows[0].countOfUp).toBeLessThan(99999);
  });

  it("keeps several tags merged into one series on the raw rows", async () => {
    await markBackfill(true);
    await knex("monitoring_data_bucket").update({ count_of_up: 99999 });
    const rows = await repo.getStatusCountsByInterval(["alpha", "beta"], T0 - DAY, DAY, 4);
    expect(rows[0].countOfUp).toBeLessThan(99999);
  });

  it("stays current: a new raw row written through the repository shows in the next read", async () => {
    await markBackfill(true);
    const start = T0 - DAY;
    const before = await repo.getStatusCountsByIntervalGroupedByMonitor(["gamma"], start, DAY, 5);
    await repo.insertMonitoringData({
      monitor_tag: "gamma",
      timestamp: T0 + 3 * DAY,
      status: "DOWN",
      latency: 10,
      type: "REALTIME",
    } as never);
    const after = await repo.getStatusCountsByIntervalGroupedByMonitor(["gamma"], start, DAY, 5);
    const want = await raw(() => repo.getStatusCountsByIntervalGroupedByMonitor(["gamma"], start, DAY, 5));
    expect(round(after)).toEqual(round(want));
    expect(after.reduce((a, r) => a + r.countOfDown, 0)).toBe(before.reduce((a, r) => a + r.countOfDown, 0) + 1);
  });
});

// Upstream v4.3.9 stores NULL for a check without a reading, apart from a reading of 0.
describe("no reading and a real zero in the rollup", () => {
  const START = T0 + 10 * DAY; // no seeded rows
  const write = (minute: number, latency: number | null, status = latency === null ? "DOWN" : "UP") =>
    repo.insertMonitoringData({
      monitor_tag: "alpha",
      timestamp: START + minute * 60,
      status,
      latency,
      type: "REALTIME",
    });
  const bucket = (minute: number) =>
    knex("monitoring_data_bucket")
      .where({ monitor_tag: "alpha", bucket_ts: bucketStart(START + minute * 60) })
      .first();

  /** The day from the rollup, after checking that the raw rows give the same, on both read paths. */
  const day = async () => {
    const [got] = await repo.getStatusCountsByInterval("alpha", START, DAY, 1);
    const [want] = await raw(() => repo.getStatusCountsByInterval("alpha", START, DAY, 1));
    const [grouped] = await repo.getStatusCountsByIntervalGroupedByMonitor(["alpha"], START, DAY, 1);
    expect(got).toEqual(want);
    expect(grouped).toEqual({ monitor_tag: "alpha", ...got });
    return got;
  };
  const views = async (unit?: string) => {
    const display = unit === undefined ? null : { unit };
    const { avgLatency, minLatency, maxLatency } = UptimeCalculator([await day()], undefined, undefined, display);
    return { avgLatency, minLatency, maxLatency };
  };

  beforeEach(async () => {
    await markBackfill(true);
    expect(await repo.getStatusCountsByInterval("alpha", START, DAY, 1)).toEqual([]);
  });

  it("leaves a check without a reading out of the average, min, max and count", async () => {
    // Three buckets: readings with a gap, only checks without a reading, and one reading.
    await write(0, 10);
    await write(1, null);
    await write(2, 20);
    await write(15, null);
    await write(16, null);
    await write(30, 60);
    expect(await day()).toMatchObject({
      avgLatency: 30,
      minLatency: 10,
      maxLatency: 60,
      latencyCount: 3,
      countOfDown: 3,
    });
  });

  it("counts a real zero in the average, min, max and count", async () => {
    await write(0, 0);
    await write(1, 10);
    await write(2, null);
    await write(15, 0);
    await write(30, null);
    expect(await day()).toMatchObject({ avgLatency: 10 / 3, minLatency: 0, maxLatency: 10, latencyCount: 3 });
    expect(await views("°C")).toEqual({ avgLatency: "3.33 °C", minLatency: "0 °C", maxLatency: "10 °C" });
  });

  it("keeps a bucket of zeros apart from a bucket without readings", async () => {
    await write(0, null);
    expect(await bucket(0)).toMatchObject({ latency_sum: 0, latency_count: 0, max_latency: null, min_latency: null });
    expect((await day()).latencyCount).toBe(0);
    expect(await views("°C")).toEqual({ avgLatency: "", minLatency: "", maxLatency: "" });

    await write(15, 0);
    expect(await bucket(15)).toMatchObject({ latency_sum: 0, latency_count: 1, max_latency: 0, min_latency: 0 });
    expect((await day()).latencyCount).toBe(1);
    expect(await views("°C")).toEqual({ avgLatency: "0 °C", minLatency: "0 °C", maxLatency: "0 °C" });
    // Without a unit the value is a time, and 0 stays hidden.
    expect(await views()).toEqual({ avgLatency: "", minLatency: "", maxLatency: "" });
  });

  it("keeps the maximum of negative values apart from a bucket without readings", async () => {
    await write(0, -5);
    await write(1, -2);
    await write(15, null);
    expect(await day()).toMatchObject({ avgLatency: -3.5, minLatency: -5, maxLatency: -2, latencyCount: 2 });
  });

  it("adds new checks without a reading to a bucket rolled up before the upgrade", async () => {
    // Earlier versions stored 0 for a failed check, and the backfill rolled those rows up.
    await knex("monitoring_data").insert(
      [100, 0, 200].map((latency, i) => ({
        monitor_tag: "alpha",
        timestamp: START + i * 60,
        status: latency ? "UP" : "DOWN",
        latency,
        type: "REALTIME",
      })),
    );
    await knex.transaction((trx) => rebuildAllBucketsForTag(trx, "alpha"));
    const before = await day();
    expect(before).toMatchObject({ avgLatency: 100, minLatency: 0, maxLatency: 200, latencyCount: 3 });

    // The same bucket and a later one get checks after the upgrade: the latency figures do not move.
    await write(3, null);
    await write(20, null);
    expect(await day()).toEqual({ ...before, countOfDown: before.countOfDown + 2 });
  });

  it("drops an old zero from the bucket when the row is rewritten without a reading", async () => {
    await write(0, 100);
    await write(1, 0, "DOWN");
    expect(await day()).toMatchObject({ avgLatency: 50, minLatency: 0, latencyCount: 2 });
    await write(1, null);
    expect(await day()).toMatchObject({ avgLatency: 100, minLatency: 100, maxLatency: 100, latencyCount: 1 });
  });

  it("verify tells a stored zero from no reading", async () => {
    await write(0, null);
    expect(await verifyBucketsForTag(knex, "alpha", START, START)).toEqual([]);
    await knex("monitoring_data_bucket")
      .where({ monitor_tag: "alpha", bucket_ts: START })
      .update({ latency_count: 1, max_latency: 0, min_latency: 0 });
    const fields = (await verifyBucketsForTag(knex, "alpha", START, START)).map((d) => d.field);
    expect(fields).toEqual(["latency_count", "max_latency", "min_latency"]);
  });
});
