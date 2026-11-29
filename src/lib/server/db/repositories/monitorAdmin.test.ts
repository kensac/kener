import { afterEach, beforeEach, describe, expect, it } from "vitest";
import Knex from "knex";
import type { Knex as KnexType } from "knex";
import { MonitoringRepository } from "./monitoring.js";
import { MonitorAlertConfigRepository, AlertConfigWouldBeEmptyError } from "./monitorAlertConfig.js";
import { rebuildAllBucketsForTag } from "./monitoringBuckets.js";

// Monitor administration that must work through the API on a running Kener:
// chunked deletes of a monitor's history, and setting its alert config membership.

const T0 = 1767225600;
let knex: KnexType;

beforeEach(async () => {
  knex = Knex({ client: "better-sqlite3", connection: { filename: ":memory:" }, useNullAsDefault: true });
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
  await knex.schema.createTable("monitor_alerts_config", (t) => {
    t.increments("id");
    t.string("alert_for");
  });
  await knex.schema.createTable("monitor_alerts_config_monitors", (t) => {
    t.integer("monitor_alerts_id").notNullable();
    t.string("monitor_tag", 255).notNullable();
    t.timestamp("created_at");
    t.timestamp("updated_at");
    t.primary(["monitor_alerts_id", "monitor_tag"]);
  });
  await knex.schema.createTable("monitor_alerts_v2", (t) => {
    t.increments("id");
    t.integer("config_id").notNullable();
    t.string("monitor_tag");
    t.string("alert_status");
  });
});

afterEach(async () => {
  await knex.destroy();
});

describe("purgeMonitorDataByTag", () => {
  async function seed(tag: string, days: number) {
    const rows = Array.from({ length: days * 1440 }, (_, i) => ({
      monitor_tag: tag,
      timestamp: T0 + i * 60,
      status: i % 9 === 0 ? "DOWN" : "UP",
      latency: 10 + (i % 40),
      type: "REALTIME",
    }));
    for (let i = 0; i < rows.length; i += 500) await knex("monitoring_data").insert(rows.slice(i, i + 500));
    await knex.transaction((trx) => rebuildAllBucketsForTag(trx, tag));
  }

  it("removes every raw row and bucket of the monitor, over many windows", async () => {
    await seed("gone", 10);
    await seed("kept", 2);
    const keptRows = await knex("monitoring_data").where({ monitor_tag: "kept" }).count("* as n").first();
    const keptBuckets = await knex("monitoring_data_bucket").where({ monitor_tag: "kept" }).count("* as n").first();

    const repo = new MonitoringRepository(knex);
    const deleted = await repo.deleteMonitorDataByTag("gone");

    expect(deleted).toBe(10 * 1440);
    expect((await knex("monitoring_data").where({ monitor_tag: "gone" }).count("* as n").first())?.n).toBe(0);
    expect((await knex("monitoring_data_bucket").where({ monitor_tag: "gone" }).count("* as n").first())?.n).toBe(0);
    expect(await knex("monitoring_data").where({ monitor_tag: "kept" }).count("* as n").first()).toEqual(keptRows);
    expect(await knex("monitoring_data_bucket").where({ monitor_tag: "kept" }).count("* as n").first()).toEqual(keptBuckets);
  });

  it("is a no-op for a monitor with no data", async () => {
    const repo = new MonitoringRepository(knex);
    expect(await repo.deleteMonitorDataByTag("nothing")).toBe(0);
  });

  it("leaves bounded deletes on the single transaction path", async () => {
    await seed("ranged", 2);
    const repo = new MonitoringRepository(knex);
    const deleted = await repo.deleteMonitorDataByTag("ranged", T0, T0 + 3600 - 1);
    expect(deleted).toBe(60);
    expect((await knex("monitoring_data").where({ monitor_tag: "ranged" }).count("* as n").first())?.n).toBe(2 * 1440 - 60);
  });
});

describe("setAlertConfigIdsForMonitor", () => {
  let repo: MonitorAlertConfigRepository;

  beforeEach(async () => {
    await knex("monitor_alerts_config").insert([{ alert_for: "STATUS" }, { alert_for: "STATUS" }, { alert_for: "LATENCY" }]);
    // config 1 has two monitors, config 2 only "solo", config 3 none of ours
    await knex("monitor_alerts_config_monitors").insert([
      { monitor_alerts_id: 1, monitor_tag: "other" },
      { monitor_alerts_id: 1, monitor_tag: "m" },
      { monitor_alerts_id: 2, monitor_tag: "solo" },
      { monitor_alerts_id: 3, monitor_tag: "other" },
    ]);
    await knex("monitor_alerts_v2").insert([
      { config_id: 1, monitor_tag: "m", alert_status: "TRIGGERED" },
      { config_id: 1, monitor_tag: "other", alert_status: "TRIGGERED" },
    ]);
    repo = new MonitorAlertConfigRepository(knex);
  });

  it("adds, removes and reports exactly what changed", async () => {
    expect(await repo.getAlertConfigIdsForMonitor("m")).toEqual([1]);
    expect(await repo.setAlertConfigIdsForMonitor("m", [3, 2])).toEqual({ added: [2, 3], removed: [1] });
    expect(await repo.getAlertConfigIdsForMonitor("m")).toEqual([2, 3]);
    // Config 1 keeps its other monitor and that monitor's alert state; only m's is cleared.
    expect(await knex("monitor_alerts_config_monitors").where({ monitor_alerts_id: 1 }).pluck("monitor_tag")).toEqual(["other"]);
    expect(await knex("monitor_alerts_v2").pluck("monitor_tag")).toEqual(["other"]);
    expect(await knex("monitor_alerts_config").count("* as n").first()).toEqual({ n: 3 });
  });

  it("is idempotent", async () => {
    await repo.setAlertConfigIdsForMonitor("m", [1, 3]);
    expect(await repo.setAlertConfigIdsForMonitor("m", [3, 1, 1])).toEqual({ added: [], removed: [] });
    expect(await repo.getAlertConfigIdsForMonitor("m")).toEqual([1, 3]);
  });

  it("refuses to leave a config with no monitors, without writing anything", async () => {
    await expect(repo.setAlertConfigIdsForMonitor("solo", [1])).rejects.toBeInstanceOf(AlertConfigWouldBeEmptyError);
    expect(await repo.getAlertConfigIdsForMonitor("solo")).toEqual([2]);
    expect(await knex("monitor_alerts_config_monitors").where({ monitor_alerts_id: 1 }).pluck("monitor_tag")).not.toContain("solo");
  });

  it("wires a new monitor", async () => {
    expect(await repo.setAlertConfigIdsForMonitor("new", [1])).toEqual({ added: [1], removed: [] });
    expect(await repo.getAlertConfigIdsForMonitor("new")).toEqual([1]);
  });
});
