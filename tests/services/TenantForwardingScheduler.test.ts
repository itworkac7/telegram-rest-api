import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";

vi.hoisted(() => {
	process.env.SERVER_NAME = "test-server";
	process.env.FORWARDING_INTERVAL_MS = "30000";
});

let selectDistinctResult: { session_id: bigint }[] = [];
let sweepCondition: SQL | undefined;
let replayRowCount = 0;
const steps: string[] = [];
const replays: { set: Record<string, unknown>; where: SQL }[] = [];

vi.mock("../../src/database/DatabaseClient", () => ({
	DatabaseClient: {
		getInstance: () => ({
			execute: (cb: (db: unknown) => Promise<unknown>) =>
				cb({
					update: () => ({
						set: (set: Record<string, unknown>) => ({
							where: (where: SQL) => {
								steps.push("replay");
								replays.push({ set, where });
								return Promise.resolve({ rowCount: replayRowCount });
							},
						}),
					}),
					select: (fields: never) => new QueryBuilder().select(fields),
					selectDistinct: () => ({
						from: () => ({
							innerJoin: () => ({
								where: (condition: SQL) => {
									steps.push("discover");
									sweepCondition = condition;
									return Promise.resolve(selectDistinctResult);
								},
							}),
						}),
					}),
				}),
		}),
	},
}));

import { PgDialect, QueryBuilder } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";
import { TenantForwardingScheduler } from "../../src/services/TenantForwardingScheduler";
import { DeliveryDispatcher } from "../../src/services/DeliveryDispatcher";

describe("TenantForwardingScheduler (recovery sweeper)", () => {
	beforeEach(() => {
		selectDistinctResult = [];
		replayRowCount = 0;
		steps.length = 0;
		replays.length = 0;
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("wakes the dispatcher for every session with deliverable messages", async () => {
		const wakeSpy = vi
			.spyOn(DeliveryDispatcher, "wake")
			.mockImplementation(() => {});

		selectDistinctResult = [
			{ session_id: BigInt(1) },
			{ session_id: BigInt(2) },
			{ session_id: BigInt(3) },
		];

		const sweeper = new TenantForwardingScheduler();
		await (sweeper as any)["sweep"]();

		expect(wakeSpy).toHaveBeenCalledTimes(3);
		expect(wakeSpy).toHaveBeenCalledWith(BigInt(1));
		expect(wakeSpy).toHaveBeenCalledWith(BigInt(2));
		expect(wakeSpy).toHaveBeenCalledWith(BigInt(3));
	});

	it("sweeps only the active sessions of this server", async () => {
		vi.spyOn(DeliveryDispatcher, "wake").mockImplementation(() => {});

		await (new TenantForwardingScheduler() as any)["sweep"]();

		const query = new PgDialect().sqlToQuery(sweepCondition!);
		expect(query.sql).toContain('"telegram_sessions"."server_name" =');
		expect(query.sql).toContain('"telegram_sessions"."status" =');
		expect(query.params).toEqual(expect.arrayContaining(["test-server", "active"]));
	});

	it("wakes nothing when no sessions have pending messages", async () => {
		const wakeSpy = vi
			.spyOn(DeliveryDispatcher, "wake")
			.mockImplementation(() => {});

		const sweeper = new TenantForwardingScheduler();
		await (sweeper as any)["sweep"]();

		expect(wakeSpy).not.toHaveBeenCalled();
	});

	it("sweeps immediately on start, then stops cleanly", async () => {
		const wakeSpy = vi
			.spyOn(DeliveryDispatcher, "wake")
			.mockImplementation(() => {});
		vi.spyOn(console, "log").mockImplementation(() => {});

		selectDistinctResult = [{ session_id: BigInt(7) }];

		const sweeper = new TenantForwardingScheduler();
		sweeper.start();
		await new Promise((r) => setTimeout(r, 10));
		sweeper.stop();

		expect(wakeSpy).toHaveBeenCalledWith(BigInt(7));
	});

	it("replays failed, not stranded messages of this server's active sessions before waking them", async () => {
		const wakeSpy = vi.spyOn(DeliveryDispatcher, "wake").mockImplementation(() => {});
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});
		replayRowCount = 3;
		selectDistinctResult = [{ session_id: BigInt(4) }];

		await (new TenantForwardingScheduler() as any)["sweep"]();

		expect(steps).toEqual(["replay", "discover"]);
		const [replay] = replays;
		expect(replay.set).toEqual({
			status: "downloaded",
			delivery_retry_count: 0,
			next_delivery_attempt_at: null,
			delivery_failed_at: null,
			updated_at: expect.any(Date),
		});
		const query = new PgDialect().sqlToQuery(replay.where);
		expect(query.sql).toBe(
			'(("messages"."status" = $1 and ("messages"."last_delivery_error" is null or ("messages"."last_delivery_error" <> $2 and "messages"."last_delivery_error" not like $3))) and "messages"."session_id" in (select "id" from "telegram_sessions" where ("telegram_sessions"."server_name" = $4 and "telegram_sessions"."status" = $5)))',
		);
		expect(query.params).toEqual([
			"delivery_failed",
			"stranded by the old delivery cursor",
			"HTTP 4%",
			"test-server",
			"active",
		]);
		expect(logSpy).toHaveBeenCalledWith("[ForwardingSweeper] Replayed 3 failed messages");
		expect(wakeSpy).toHaveBeenCalledWith(BigInt(4));
	});

	it("does not replay messages refused with a 4xx", async () => {
		await (new TenantForwardingScheduler() as any)["sweep"]();

		const query = new PgDialect().sqlToQuery(replays[0].where);
		const [, parameter] = query.sql.match(/"last_delivery_error" not like \$(\d+)/)!;
		expect(query.params[Number(parameter) - 1]).toBe("HTTP 4%");
	});
});
