import { afterEach, beforeEach, describe, expect, it } from "vitest";
import Knex from "knex";
import type { Knex as KnexType } from "knex";
import { MonitoringRepository } from "./monitoring.js";
import { rebuildAllBucketsForTag, ROLLUP_BACKFILL_STATE_KEY, windowFitsBuckets } from "./monitoringBuckets.js";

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
    .insert({ key: ROLLUP_BACKFILL_STATE_KEY, value: JSON.stringify({ done, completedTags: done ? TAGS : [] }), data_type: "object" })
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
    await knex("monitoring_data_bucket").where({ monitor_tag: "alpha" }).orderBy("bucket_ts").limit(1).update({ count_of_up: 99999 });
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
    await repo.insertMonitoringData({ monitor_tag: "gamma", timestamp: T0 + 3 * DAY, status: "DOWN", latency: 10, type: "REALTIME" } as never);
    const after = await repo.getStatusCountsByIntervalGroupedByMonitor(["gamma"], start, DAY, 5);
    const want = await raw(() => repo.getStatusCountsByIntervalGroupedByMonitor(["gamma"], start, DAY, 5));
    expect(round(after)).toEqual(round(want));
    expect(after.reduce((a, r) => a + r.countOfDown, 0)).toBe(before.reduce((a, r) => a + r.countOfDown, 0) + 1);
  });
});
