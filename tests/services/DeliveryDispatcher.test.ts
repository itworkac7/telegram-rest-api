import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";

vi.hoisted(() => {
	process.env.CALLBACK_RETRY_BASE_DELAY_SECONDS = "5";
	process.env.CALLBACK_MAX_RETRIES = "3";
	process.env.CALLBACK_TIMEOUT_MS = "4000";
	process.env.SERVER_NAME = "test-server";
});

// ── Mock DatabaseClient ─────────────────────────────────────────────
// The dispatcher calls `DatabaseClient.getInstance().execute(cb)`.
// Our mock captures the callback and runs it against a fake Drizzle db
// that uses a chainable query builder pattern.

interface TrackedUpdate {
	set: Record<string, unknown>;
	joinedTable: unknown;
	where: RenderedCondition;
}

interface RenderedCondition {
	sql: string;
	params: unknown[];
}

interface TrackedDelete {
	called: boolean;
}

let selectResult: Record<string, unknown>[] = [];
let selectResultQueue: Record<string, unknown>[][] = [];
let updateRowCount = 0;
const trackedUpdates: TrackedUpdate[] = [];
const trackedDeletes: TrackedDelete[] = [];
const trackedSelectConditions: RenderedCondition[] = [];
const trackedOrderings: RenderedCondition[] = [];
const trackedLimits: number[] = [];

const pgDialect = new PgDialect();

function renderCondition(condition: SQL): RenderedCondition {
	const { sql, params } = pgDialect.sqlToQuery(condition);
	return { sql, params };
}

function nextSelectResult(): Record<string, unknown>[] {
	return selectResultQueue.shift() ?? selectResult;
}

function createMockDb() {
	const mockDb: Record<string, unknown> = {
		select: () => ({
			from: () => ({
				where: (condition: SQL) => {
					trackedSelectConditions.push(renderCondition(condition));
					return {
						orderBy: (ordering: SQL) => {
							trackedOrderings.push(renderCondition(ordering));
							return {
								limit: (limit: number) => {
									trackedLimits.push(limit);
									return Promise.resolve(nextSelectResult());
								},
							};
						},
						limit: () => Promise.resolve(nextSelectResult()),
					};
				},
				orderBy: () => ({
					limit: () => Promise.resolve(nextSelectResult()),
				}),
			}),
		}),
		update: () => ({
			set: (data: Record<string, unknown>) => ({
				from: (joinedTable: unknown) => ({
					where: (condition: SQL) => {
						trackedUpdates.push({
							set: data,
							joinedTable,
							where: renderCondition(condition),
						});
						return Promise.resolve({ rowCount: updateRowCount });
					},
				}),
				where: (condition: SQL) => {
					trackedUpdates.push({
						set: data,
						joinedTable: undefined,
						where: renderCondition(condition),
					});
					return Promise.resolve({ rowCount: updateRowCount });
				},
			}),
		}),
		delete: () => ({
			where: () => {
				trackedDeletes.push({ called: true });
				return Promise.resolve({});
			},
		}),
	};
	return mockDb;
}

interface MessageRow {
	id: bigint;
	session_id: bigint;
	raw_payload: string;
	status: string;
	delivery_retry_count: number;
	next_delivery_attempt_at: Date | null;
	last_delivery_error: string | null;
}

// When set, the dispatcher runs against these rows instead of the tracking fake.
let messageTable: MessageRow[] | null = null;

const UNDELIVERED_SQL =
	'("messages"."session_id" = $1 and ("messages"."status" = $2 or ("messages"."status" = $3 and ("messages"."last_delivery_error" is null or ("messages"."last_delivery_error" <> $4 and "messages"."last_delivery_error" not like $5)))))';

function undeliveredRows(condition: SQL): MessageRow[] {
	const { sql, params } = renderCondition(condition);
	expect(sql).toBe(UNDELIVERED_SQL);
	const [sessionId, queued, failed, stranded, refusedPattern] = params;
	const refusedPrefix = String(refusedPattern).replace(/%$/, "");
	return messageTable!
		.filter(
			(row) =>
				row.session_id === sessionId &&
				(row.status === queued ||
					(row.status === failed &&
						row.last_delivery_error !== stranded &&
						!row.last_delivery_error?.startsWith(refusedPrefix))),
		)
		.sort((a, b) => Number(a.id - b.id));
}

function createTableDb() {
	const rowById = (condition: SQL) => {
		const [id] = renderCondition(condition).params;
		return messageTable!.find((row) => row.id === id);
	};
	return {
		select: (fields: Record<string, unknown>) => ({
			from: (table: unknown) => ({
				where: (condition: SQL) => {
					if (table === telegramSessions) {
						return { limit: () => Promise.resolve([{ callback_url: CALLBACK_URL }]) };
					}
					const rows = undeliveredRows(condition);
					return Object.assign(Promise.resolve([{ count: rows.length }]), {
						orderBy: () => ({
							limit: (limit: number) =>
								Promise.resolve(rows.slice(0, limit).map((row) => ({ ...row }))),
						}),
					});
				},
			}),
		}),
		update: () => ({
			set: (data: Record<string, unknown>) => ({
				where: (condition: SQL) => {
					Object.assign(rowById(condition)!, data);
					return Promise.resolve({ rowCount: 1 });
				},
			}),
		}),
		delete: () => ({
			where: (condition: SQL) => {
				messageTable = messageTable!.filter((row) => row !== rowById(condition));
				return Promise.resolve({ rowCount: 1 });
			},
		}),
	};
}

vi.mock("../../src/database/DatabaseClient", () => ({
	DatabaseClient: {
		getInstance: () => ({
			execute: (cb: (db: any) => Promise<unknown>) =>
				cb(messageTable ? createTableDb() : createMockDb()),
		}),
	},
}));

import { DeliveryDispatcher, STRANDED_ERROR } from "../../src/services/DeliveryDispatcher";
import { telegramSessions, tenantMessageState } from "../../src/database/schema";

// ── Helpers ──────────────────────────────────────────────────────────

const SESSION_ID = BigInt(1);
const CALLBACK_URL = "https://example.com/callback";

function callForwardNext(
	sessionId = SESSION_ID,
	callbackUrl = CALLBACK_URL,
): Promise<bigint | null> {
	return (DeliveryDispatcher as any)["forwardNext"](sessionId, callbackUrl);
}

function mockFetchOk(): void {
	vi.stubGlobal(
		"fetch",
		vi.fn().mockResolvedValue({ ok: true, status: 200, statusText: "OK" }),
	);
}

function mockFetchFail(status = 500, statusText = "Internal Server Error"): void {
	vi.stubGlobal(
		"fetch",
		vi.fn().mockResolvedValue({ ok: false, status, statusText }),
	);
}

// ── Tests ────────────────────────────────────────────────────────────

describe("DeliveryDispatcher.forwardNext", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		selectResult = [];
		updateRowCount = 0;
		trackedUpdates.length = 0;
		trackedDeletes.length = 0;
		trackedSelectConditions.length = 0;
		trackedOrderings.length = 0;
		trackedLimits.length = 0;
		selectResultQueue = [];
		(DeliveryDispatcher as any).running.clear();
		(DeliveryDispatcher as any).pendingWake.clear();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	// ── 1. Successful delivery ───────────────────────────────────────
	it("deletes the message without touching the cursor on successful delivery", async () => {
		selectResult = [
			{
				id: BigInt(10),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 0,
				next_delivery_attempt_at: null,
			},
		];

		mockFetchOk();

		const result = await callForwardNext();

		expect(result).toBe(BigInt(10));

		expect(trackedUpdates).toEqual([]);

		expect(trackedDeletes.length).toBeGreaterThanOrEqual(1);
	});

	// ── 2. First failure schedules retry ─────────────────────────────
	it("increments retry count and sets next_delivery_attempt_at on first failure", async () => {
		selectResult = [
			{
				id: BigInt(20),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 0,
				next_delivery_attempt_at: null,
			},
		];

		mockFetchFail();

		const before = Date.now();
		const result = await callForwardNext();
		const after = Date.now();

		expect(result).toBeNull();
		expect(trackedUpdates.length).toBe(1);

		const updateData = trackedUpdates[0].set;
		expect(updateData.delivery_retry_count).toBe(1);
		expect(updateData.last_delivery_error).toBe(
			"HTTP 500 Internal Server Error",
		);

		const nextAttempt = (updateData.next_delivery_attempt_at as Date).getTime();
		expect(nextAttempt).toBeGreaterThanOrEqual(before + 5000);
		expect(nextAttempt).toBeLessThanOrEqual(after + 5000 + 50);
	});

	// ── 3. Linear back-off delay ─────────────────────────────────────
	it("computes delay as attempt * base (linear back-off)", async () => {
		selectResult = [
			{
				id: BigInt(30),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 1,
				next_delivery_attempt_at: null,
			},
		];

		mockFetchFail();

		const before = Date.now();
		const result = await callForwardNext();
		const after = Date.now();

		expect(result).toBeNull();
		const updateData = trackedUpdates[0].set;
		expect(updateData.delivery_retry_count).toBe(2);

		const nextAttempt = (updateData.next_delivery_attempt_at as Date).getTime();
		expect(nextAttempt).toBeGreaterThanOrEqual(before + 10000);
		expect(nextAttempt).toBeLessThanOrEqual(after + 10000 + 50);
	});

	// ── 4. Retry delay not elapsed ───────────────────────────────────
	it("returns null without calling fetch when retry delay has not elapsed", async () => {
		const futureDate = new Date(Date.now() + 60_000);
		selectResult = [
			{
				id: BigInt(40),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 1,
				next_delivery_attempt_at: futureDate,
			},
		];

		const fetchSpy = vi.fn();
		vi.stubGlobal("fetch", fetchSpy);

		const result = await callForwardNext();

		expect(result).toBeNull();
		expect(fetchSpy).not.toHaveBeenCalled();
	});

	// ── 5. Permanent failure after max retries ───────────────────────
	it("marks message as delivery_failed when retries are exhausted", async () => {
		selectResult = [
			{
				id: BigInt(50),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 2,
				next_delivery_attempt_at: null,
			},
		];

		mockFetchFail(503, "Service Unavailable");

		const result = await callForwardNext();

		expect(result).toBeNull();

		const msgUpdate = trackedUpdates.find(
			(u) => "status" in u.set && u.set.status === "delivery_failed",
		);
		expect(msgUpdate).toBeDefined();
		expect(msgUpdate!.set.delivery_retry_count).toBe(3);
		expect(msgUpdate!.set.last_delivery_error).toBe(
			"HTTP 503 Service Unavailable",
		);
		expect(msgUpdate!.set.next_delivery_attempt_at).toBeNull();

		expect(
			trackedUpdates.find((u) => "last_forwarded_id" in u.set),
		).toBeUndefined();
	});

	// ── 7. No more messages returns null ──────────────────────────────
	it("returns null when there are no messages to forward", async () => {
		selectResult = [];

		const fetchSpy = vi.fn();
		vi.stubGlobal("fetch", fetchSpy);

		const result = await callForwardNext();

		expect(result).toBeNull();
		expect(fetchSpy).not.toHaveBeenCalled();
	});

	// ── 8. Empty payload treated as success ──────────────────────────
	it("treats null raw_payload as successful delivery and deletes the message", async () => {
		selectResult = [
			{
				id: BigInt(80),
				raw_payload: null,
				status: "downloaded",
				delivery_retry_count: 0,
				next_delivery_attempt_at: null,
			},
		];

		const fetchSpy = vi.fn();
		vi.stubGlobal("fetch", fetchSpy);

		const result = await callForwardNext();

		expect(result).toBe(BigInt(80));
		expect(fetchSpy).not.toHaveBeenCalled();
		expect(trackedDeletes.length).toBeGreaterThanOrEqual(1);
	});

	// ── New: selection by status, not by cursor ───────────────────────
	it("selects the oldest undelivered, not stranded message of the session", async () => {
		selectResult = [];

		await callForwardNext();

		expect(trackedSelectConditions).toHaveLength(1);
		const condition = trackedSelectConditions[0];
		expect(condition.sql).toBe(UNDELIVERED_SQL);
		expect(condition.params).toEqual([SESSION_ID, "downloaded", "delivery_failed", STRANDED_ERROR, "HTTP 4%"]);
		expect(trackedOrderings).toHaveLength(1);
		expect(trackedOrderings[0].sql).toBe('"messages"."id" asc');
		expect(trackedLimits).toEqual([1]);
	});

	it("looks the session up only while its row is active", async () => {
		vi.spyOn(console, "warn").mockImplementation(() => {});

		await (DeliveryDispatcher as any)["drainSession"](SESSION_ID);

		expect(trackedSelectConditions).toHaveLength(1);
		const condition = trackedSelectConditions[0];
		expect(condition.sql).toContain('"telegram_sessions"."id" = $1');
		expect(condition.sql).toContain('"telegram_sessions"."status" = $2');
		expect(condition.params).toEqual([SESSION_ID, "active"]);
	});

	it("delivers a lower id that became visible after a higher id was delivered", async () => {
		const downloadedRow = (id: number) => ({
			id: BigInt(id),
			raw_payload: `{"text":"message ${id}"}`,
			status: "downloaded",
			delivery_retry_count: 0,
			next_delivery_attempt_at: null,
		});
		selectResultQueue = [[downloadedRow(7)], [downloadedRow(5)], []];
		const fetchSpy = vi
			.fn()
			.mockResolvedValue({ ok: true, status: 200, statusText: "OK" });
		vi.stubGlobal("fetch", fetchSpy);

		const deliveredIds = [
			await callForwardNext(),
			await callForwardNext(),
			await callForwardNext(),
		];

		expect(deliveredIds).toEqual([BigInt(7), BigInt(5), null]);
		expect(fetchSpy.mock.calls.map(([, options]) => options.body)).toEqual([
			'{"text":"message 7"}',
			'{"text":"message 5"}',
		]);
		for (const condition of trackedSelectConditions) {
			expect(condition.sql).not.toContain('"messages"."id" >');
		}
	});

	// ── 9. Callback POST carries an abort timeout ─────────────────────
	it("passes an AbortSignal to the callback fetch", async () => {
		selectResult = [
			{
				id: BigInt(90),
				raw_payload: '{"text":"hello"}',
				status: "downloaded",
				delivery_retry_count: 0,
				next_delivery_attempt_at: null,
			},
		];

		const fetchSpy = vi
			.fn()
			.mockResolvedValue({ ok: true, status: 200, statusText: "OK" });
		vi.stubGlobal("fetch", fetchSpy);

		await callForwardNext();

		expect(fetchSpy).toHaveBeenCalledTimes(1);
		const options = fetchSpy.mock.calls[0][1];
		expect(options.signal).toBeInstanceOf(AbortSignal);
	});
});

describe("DeliveryDispatcher.wake coalescing", () => {
	beforeEach(() => {
		(DeliveryDispatcher as any).running.clear();
		(DeliveryDispatcher as any).pendingWake.clear();
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	async function settle(): Promise<void> {
		// Let the async chain fully unwind.
		for (let i = 0; i < 10; i++) await Promise.resolve();
	}

	it("runs a single chain for concurrent wakes and re-drains once", async () => {
		const drainSpy = vi
			.spyOn(DeliveryDispatcher as any, "drainSession")
			.mockResolvedValue(undefined);

		DeliveryDispatcher.wake(SESSION_ID);
		DeliveryDispatcher.wake(SESSION_ID); // lands while chain is running
		DeliveryDispatcher.wake(SESSION_ID); // coalesces with the previous wake

		expect(DeliveryDispatcher.isRunning(SESSION_ID)).toBe(true);
		await settle();

		// First drain from wake #1, one re-drain for the coalesced #2/#3.
		expect(drainSpy).toHaveBeenCalledTimes(2);
		expect(DeliveryDispatcher.isRunning(SESSION_ID)).toBe(false);
	});

	it("starts a fresh chain for a wake after the previous chain went idle", async () => {
		const drainSpy = vi
			.spyOn(DeliveryDispatcher as any, "drainSession")
			.mockResolvedValue(undefined);

		DeliveryDispatcher.wake(SESSION_ID);
		await settle();
		expect(drainSpy).toHaveBeenCalledTimes(1);

		DeliveryDispatcher.wake(SESSION_ID);
		await settle();
		expect(drainSpy).toHaveBeenCalledTimes(2);
		expect(DeliveryDispatcher.isRunning(SESSION_ID)).toBe(false);
	});

	it("keeps the chain alive when drainSession rejects", async () => {
		vi.spyOn(console, "error").mockImplementation(() => {});
		const drainSpy = vi
			.spyOn(DeliveryDispatcher as any, "drainSession")
			.mockRejectedValue(new Error("boom"));

		DeliveryDispatcher.wake(SESSION_ID);
		await settle();

		expect(drainSpy).toHaveBeenCalledTimes(1);
		expect(DeliveryDispatcher.isRunning(SESSION_ID)).toBe(false);

		// The session is not stuck: a later wake starts a new chain.
		DeliveryDispatcher.wake(SESSION_ID);
		await settle();
		expect(drainSpy).toHaveBeenCalledTimes(2);
	});
});

describe("DeliveryDispatcher.discardStrandedMessages", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		updateRowCount = 0;
		trackedUpdates.length = 0;
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("discards rows stranded behind the old cursor", async () => {
		updateRowCount = 3;
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await DeliveryDispatcher.discardStrandedMessages();

		expect(trackedUpdates).toHaveLength(1);
		expect(trackedUpdates[0].set).toEqual({
			status: "delivery_failed",
			delivery_failed_at: expect.any(Date),
			last_delivery_error: "stranded by the old delivery cursor",
		});
		expect(trackedUpdates[0].joinedTable).toBe(tenantMessageState);
		const condition = trackedUpdates[0].where;
		expect(condition.sql).toContain(
			'"messages"."session_id" = "tenant_message_state"."session_id"',
		);
		expect(condition.sql).toContain(
			'"messages"."id" <= "tenant_message_state"."last_forwarded_id"',
		);
		expect(condition.sql).toContain('"messages"."status" = $1');
		expect(condition.sql).not.toContain("select");
		expect(condition.params).toEqual(["downloaded"]);
		expect(logSpy).toHaveBeenCalledWith(
			"[DeliveryDispatcher] Discarded 3 messages stranded by the old delivery cursor",
		);
	});
});

describe("DeliveryDispatcher order behind a failed message", () => {
	function row(id: number, status: string, extra: Partial<MessageRow> = {}): MessageRow {
		return {
			id: BigInt(id),
			session_id: SESSION_ID,
			raw_payload: `{"id":${id}}`,
			status,
			delivery_retry_count: status === "delivery_failed" ? 3 : 0,
			next_delivery_attempt_at: null,
			last_delivery_error: status === "delivery_failed" ? "fetch failed" : null,
			...extra,
		};
	}

	let posted: string[];
	let failingPayloads: Set<string>;
	let refusedPayloads: Set<string>;

	beforeEach(() => {
		posted = [];
		failingPayloads = new Set();
		refusedPayloads = new Set();
		vi.stubGlobal(
			"fetch",
			vi.fn(async (_url: string, options: { body: string }) => {
				posted.push(options.body);
				if (refusedPayloads.has(options.body)) {
					return { ok: false, status: 403, statusText: "Forbidden" };
				}
				return failingPayloads.has(options.body)
					? { ok: false, status: 503, statusText: "Service Unavailable" }
					: { ok: true, status: 200, statusText: "OK" };
			}),
		);
		vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.spyOn(console, "error").mockImplementation(() => {});
		(DeliveryDispatcher as any).running.clear();
		(DeliveryDispatcher as any).pendingWake.clear();
	});

	afterEach(() => {
		messageTable = null;
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	const drain = () => (DeliveryDispatcher as any)["drainSession"](SESSION_ID);

	it.each(["fetch failed", "HTTP 503 Service Unavailable"])("holds newer messages behind one failed with '%s' until it is reset, then delivers in id order", async (error) => {
		messageTable = [row(1, "delivery_failed", { last_delivery_error: error }), row(2, "downloaded")];

		await drain();
		expect(posted).toEqual([]);

		Object.assign(messageTable[0], { status: "downloaded", delivery_retry_count: 0 });
		await drain();

		expect(posted).toEqual(['{"id":1}', '{"id":2}']);
		expect(messageTable).toEqual([]);
	});

	it("never sends a stranded message and lets the newer ones pass it", async () => {
		messageTable = [row(1, "delivery_failed", { last_delivery_error: STRANDED_ERROR }), row(2, "downloaded")];

		await drain();
		await expect(DeliveryDispatcher.flush(SESSION_ID, CALLBACK_URL)).resolves.toBe(true);

		expect(posted).toEqual(['{"id":2}']);
		expect(messageTable.map((message) => message.id)).toEqual([BigInt(1)]);
	});

	it("marks a message refused with a 4xx failed after its attempts and then delivers the next one", async () => {
		messageTable = [
			row(1, "downloaded", { delivery_retry_count: 2, last_delivery_error: "HTTP 403 Forbidden" }),
			row(2, "downloaded"),
		];
		refusedPayloads.add('{"id":1}');

		await drain();
		expect(posted).toEqual(['{"id":1}']);
		expect(messageTable[0].status).toBe("delivery_failed");

		await drain();
		expect(posted).toEqual(['{"id":1}', '{"id":2}']);
		expect(messageTable.map((message) => message.id)).toEqual([BigInt(1)]);
	});

	it("answers true from the flush without a POST when only refused messages are left", async () => {
		messageTable = [row(1, "delivery_failed", { last_delivery_error: "HTTP 403 Forbidden" })];

		await expect(DeliveryDispatcher.flush(SESSION_ID, CALLBACK_URL)).resolves.toBe(true);

		expect(posted).toEqual([]);
	});

	it("flushes failed and backed-off messages in id order and answers true when none is left", async () => {
		messageTable = [
			row(1, "delivery_failed"),
			row(2, "downloaded", { delivery_retry_count: 1, next_delivery_attempt_at: new Date(Date.now() + 60_000) }),
			row(3, "downloaded"),
		];

		await expect(DeliveryDispatcher.flush(SESSION_ID, CALLBACK_URL)).resolves.toBe(true);

		expect(posted).toEqual(['{"id":1}', '{"id":2}', '{"id":3}']);
		expect(messageTable).toEqual([]);
	});

	it("stops the flush at the first failed POST and answers false", async () => {
		messageTable = [row(1, "delivery_failed"), row(2, "downloaded"), row(3, "downloaded")];
		failingPayloads.add('{"id":2}');

		await expect(DeliveryDispatcher.flush(SESSION_ID, CALLBACK_URL)).resolves.toBe(false);

		expect(posted).toEqual(['{"id":1}', '{"id":2}']);
		expect(messageTable.map((message) => [message.id, message.delivery_retry_count])).toEqual([
			[BigInt(2), 1],
			[BigInt(3), 0],
		]);
	});
});
