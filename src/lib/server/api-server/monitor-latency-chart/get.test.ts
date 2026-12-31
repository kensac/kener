import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";

// Fork: the route aggregates in SQL, so the test runs the real query on in-memory SQLite.
const fixture = vi.hoisted(() => ({ monitor: {} as object, knex: undefined as unknown }));
vi.mock("$lib/server/db/db", async () => {
  const { default: Knex } = await import("knex");
  const { MonitoringRepository } = await import("$lib/server/db/repositories/monitoring");
  const knex = Knex({ client: "better-sqlite3", connection: { filename: ":memory:" }, useNullAsDefault: true });
  fixture.knex = knex;
  const monitoring = new MonitoringRepository(knex);
  return {
    default: {
      getMonitors: async () => [fixture.monitor],
      getLatencyByInterval: monitoring.getLatencyByInterval.bind(monitoring),
    },
  };
});
vi.mock("$lib/server/controllers/userController", () => ({
  GetLoggedInSession: async () => null,
  CanSeeHiddenMonitors: async () => false,
}));

import type { Knex } from "knex";
import type { APIServerRequest } from "$lib/server/types/api-server";
import { GetMinuteStartNowTimestampUTC } from "$lib/server/tool";
import get from "./get";

const knex = () => fixture.knex as Knex;

/** The chart point of the interval that holds one value per minute, the last one a minute ago. */
const lastPoint = async (values: (number | null)[], unit?: string) => {
  const now = GetMinuteStartNowTimestampUTC();
  fixture.monitor = { tag: "api", monitor_settings_json: unit ? JSON.stringify({ value_display: { unit } }) : null };
  await knex()("monitoring_data").del();
  await knex()("monitoring_data").insert(
    values.map((latency, i) => ({ monitor_tag: "api", timestamp: now - (i + 1) * 60, latency })),
  );
  // 6h: intervals of 10 minutes
  const res = await get({ query: new URLSearchParams("tag=api&range=6h"), cookies: {} } as APIServerRequest);
  const points = ((await res.json()) as { data: Record<"avgLatency" | "minLatency" | "maxLatency", number | null>[] })
    .data;
  const { avgLatency, minLatency, maxLatency } = points[points.length - 1];
  return { avgLatency, minLatency, maxLatency };
};

describe("GET /dashboard-apis/monitor-latency-chart average", () => {
  // The fixture and the handler must read the same minute.
  beforeAll(async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date("2026-01-01T12:00:30Z"));
    await knex().schema.createTable("monitoring_data", (t) => {
      t.string("monitor_tag", 255).notNullable();
      t.integer("timestamp").notNullable();
      t.float("latency");
      t.primary(["monitor_tag", "timestamp"]);
    });
  });
  afterAll(async () => {
    vi.useRealTimers();
    await knex().destroy();
  });

  it("keeps the fraction of a value with a unit", async () => {
    expect((await lastPoint([-0.25, -0.25, null], "°C")).avgLatency).toBe(-0.25);
  });

  it("rounds a time to whole milliseconds", async () => {
    expect((await lastPoint([10, 11, 0, null])).avgLatency).toBe(11);
  });

  it("counts a real zero of a value with a unit, but not a check without a reading", async () => {
    expect(await lastPoint([0, 10, null], "°C")).toEqual({ avgLatency: 5, minLatency: 0, maxLatency: 10 });
    expect(await lastPoint([0, null], "°C")).toEqual({ avgLatency: 0, minLatency: 0, maxLatency: 0 });
  });

  it("shows nothing when no check has a reading", async () => {
    const nothing = { avgLatency: null, minLatency: null, maxLatency: null };
    expect(await lastPoint([null, null], "°C")).toEqual(nothing);
    expect(await lastPoint([null, null])).toEqual(nothing);
  });
});
