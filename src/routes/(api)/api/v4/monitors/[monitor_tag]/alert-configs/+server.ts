import { json, type RequestHandler } from "@sveltejs/kit";
import {
  GetAlertConfigIdsForMonitor,
  SetAlertConfigIdsForMonitor,
} from "$lib/server/controllers/monitorAlertConfigController";
import type { BadRequestResponse } from "$lib/types/api";
import { readRequestBody } from "$lib/server/requestBody";
import { AlertConfigWouldBeEmptyError } from "$lib/server/db/repositories/monitorAlertConfig";

// Which alert configs a monitor belongs to. Lets an API client wire a new monitor to alerting
// without the admin UI, and without editing the database under a running Kener.

const badRequest = (message: string, status = 400) =>
  json({ error: { code: status === 409 ? "CONFLICT" : "BAD_REQUEST", message } } satisfies BadRequestResponse, {
    status,
  });

export const GET: RequestHandler = async ({ locals }) => {
  const monitor = locals.monitor!;
  return json({ monitor_tag: monitor.tag, alert_config_ids: await GetAlertConfigIdsForMonitor(monitor.tag) });
};

/**
 * PUT { "alert_config_ids": [1, 2] }: the monitor ends up in exactly these configs. Idempotent.
 * 400 for an unknown or malformed id; 409 if leaving a config would leave it with no monitors.
 */
export const PUT: RequestHandler = async ({ locals, request }) => {
  const monitor = locals.monitor!;
  const body = await readRequestBody<{ alert_config_ids: number[] }>(
    request,
    "PUT /api/v4/monitors/{monitor_tag}/alert-configs",
  );
  if (body instanceof Response) return body;
  const ids = body.alert_config_ids;
  if (!ids.every((id) => Number.isInteger(id) && id > 0)) {
    return badRequest("alert_config_ids must be positive integers");
  }
  try {
    const changed = await SetAlertConfigIdsForMonitor(monitor.tag, ids);
    return json({
      monitor_tag: monitor.tag,
      alert_config_ids: await GetAlertConfigIdsForMonitor(monitor.tag),
      ...changed,
    });
  } catch (e) {
    if (e instanceof AlertConfigWouldBeEmptyError) return badRequest(e.message, 409);
    if (e instanceof Error && /not found/.test(e.message)) return badRequest(e.message);
    throw e;
  }
};
