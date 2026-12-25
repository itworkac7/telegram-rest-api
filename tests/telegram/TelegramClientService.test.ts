import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { DrizzleQueryError } from "drizzle-orm";

const startedHandlers: {
	start: ReturnType<typeof vi.fn>;
	stop: ReturnType<typeof vi.fn>;
	constructorArguments: unknown[];
}[] = [];

vi.mock("../../src/telegram/EventHandler", () => ({
	EventHandler: class {
		start = vi.fn().mockResolvedValue(undefined);
		stop = vi.fn();
		constructorArguments: unknown[];
		constructor(...constructorArguments: unknown[]) {
			this.constructorArguments = constructorArguments;
			startedHandlers.push(this);
		}
	},
}));

let databaseCalls = 0;
const probeEnd = { trigger: "probe" };

vi.mock("../../src/database/DatabaseClient", () => ({
	DatabaseClient: {
		getInstance: () => ({
			execute: () => {
				databaseCalls += 1;
				return Promise.resolve(
					databaseCalls === 1
						? [{ callback_url: "https://example.com/callback", telegram_user_id: "42" }]
						: { rowCount: 1 },
				);
			},
		}),
	},
}));

vi.mock("../../src/services/SessionCallbackService", () => ({
	SessionCallbackService: { notify: vi.fn().mockResolvedValue(true) },
}));

import { PgDialect } from "drizzle-orm/pg-core";
import type { SQL } from "drizzle-orm";
import { DatabaseClient } from "../../src/database/DatabaseClient";
import { SessionCallbackService } from "../../src/services/SessionCallbackService";
import { TelegramClientService } from "../../src/telegram/TelegramClientService";
import { TelegramSessionWatchdog } from "../../src/telegram/TelegramSessionWatchdog";
import { DeliveryDispatcher } from "../../src/services/DeliveryDispatcher";
import { messages, telegramSessions, tenantMessageState } from "../../src/database/schema";

beforeEach(() => {
	vi.spyOn(DeliveryDispatcher, "flush").mockResolvedValue(true);
});

describe("TelegramClientService event handler", () => {
	afterEach(() => {
		startedHandlers.length = 0;
		(TelegramClientService as any).eventHandlers.clear();
	});

	it("keeps one handler after the same session is saved twice", () => {
		const client = { getClient: () => ({}) };

		(TelegramClientService as any).startEventHandler("session-1", client, "42");
		(TelegramClientService as any).startEventHandler("session-1", client, "42");

		expect(startedHandlers).toHaveLength(2);
		expect(startedHandlers[0].stop).toHaveBeenCalledTimes(1);
		expect(startedHandlers[1].stop).not.toHaveBeenCalled();
		expect((TelegramClientService as any).eventHandlers.get("session-1")).toBe(
			startedHandlers[1],
		);
	});
});

describe("TelegramClientService session problem reports", () => {
	afterEach(() => {
		startedHandlers.length = 0;
		(TelegramClientService as any).eventHandlers.clear();
		(TelegramClientService as any).sessionProblemListener = undefined;
	});

	function reportOfStartedHandler(): (kind: string, error: unknown, requestName: string) => void {
		(TelegramClientService as any).startEventHandler("session-1", { getClient: () => ({}) }, "42");
		return startedHandlers[0].constructorArguments[3] as never;
	}

	it("gives the event handler a reporter that forwards to the registered listener with the session id", () => {
		const listener = vi.fn();
		(TelegramClientService as any).sessionProblemListener = listener;
		const error = new Error("SESSION_REVOKED");

		reportOfStartedHandler()("logged_out", error, "messages.SendMessage");

		expect(listener).toHaveBeenCalledTimes(1);
		expect(listener).toHaveBeenCalledWith("session-1", "logged_out", error, "messages.SendMessage");
	});

	it("drops the report silently when no listener is registered", () => {
		(TelegramClientService as any).sessionProblemListener = undefined;
		const report = reportOfStartedHandler();

		expect(() => report("frozen", new Error("FROZEN_METHOD_INVALID"), "messages.SendMessage")).not.toThrow();
	});
});

describe("TelegramClientService.removeFromPool", () => {
	afterEach(() => {
		startedHandlers.length = 0;
		(TelegramClientService as any).pool.clear();
		(TelegramClientService as any).eventHandlers.clear();
	});

	it("stops the event handler and removes the client when the pool holds that client", () => {
		const client = { getClient: () => ({}) };
		TelegramClientService.addToPool("session-1", client as never, "42");

		expect(TelegramClientService.removeFromPool("session-1", client as never)).toBe(true);

		expect(startedHandlers[0].stop).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.isPooled("session-1")).toBe(false);
	});

	it("leaves the pool and the handler alone when the pool holds another client for that session", () => {
		const pooledClient = { getClient: () => ({}) };
		TelegramClientService.addToPool("session-1", pooledClient as never, "42");

		expect(TelegramClientService.removeFromPool("session-1", { getClient: () => ({}) } as never)).toBe(false);

		expect(startedHandlers[0].stop).not.toHaveBeenCalled();
		expect(TelegramClientService.getFromPool("session-1")).toBe(pooledClient);
	});

	it("answers false when the session is not pooled", () => {
		expect(TelegramClientService.removeFromPool("session-1", { getClient: () => ({}) } as never)).toBe(false);
	});
});

describe("a reconnect finishing next to an end of the same session", () => {
	const originalServerName = process.env.SERVER_NAME;
	let queryCount: number;
	let steps: string[];
	let updateAnswers: Promise<unknown[]>[];
	let endNotice: Promise<boolean>;
	let endingUpdate: Promise<unknown[]>;
	let connectAnswer: Promise<unknown>;
	let logoutInvoke: ReturnType<typeof vi.fn>;
	let destroy: ReturnType<typeof vi.fn>;

	function deferred<T>() {
		let resolve!: (value: T) => void;
		let reject!: (error: unknown) => void;
		const promise = new Promise<T>((settle, fail) => {
			resolve = settle;
			reject = fail;
		});
		return { promise, resolve, reject };
	}

	async function flushEverything(): Promise<void> {
		for (let turn = 0; turn < 50; turn++) await Promise.resolve();
		await new Promise((resolve) => setImmediate(resolve));
	}

	function activeRow(): Record<string, unknown> {
		return {
			id: 1n,
			session_id: "session-1",
			telegram_user_id: "777",
			callback_url: "https://example.com/callback",
			status: "active",
			disconnect_reason: null,
		};
	}

	function reconnect(watchdog = new TelegramSessionWatchdog()): Promise<void> {
		return (
			watchdog as unknown as { reconnectSession: (session: Record<string, unknown>) => Promise<void> }
		).reconnectSession(activeRow());
	}

	function end(): Promise<boolean> {
		return TelegramClientService.invalidate("session-1", "logout", { trigger: "logout" });
	}

	function closedLines(): string[] {
		return vi
			.mocked(console.log)
			.mock.calls.map(([line]) => String(line))
			.filter((line) => line.includes("ended while reconnecting"));
	}

	beforeEach(() => {
		process.env.SERVER_NAME = "server-a";
		(TelegramClientService as any).endedSessionIds.clear();
		queryCount = 0;
		steps = [];
		updateAnswers = [];
		endNotice = Promise.resolve(true);
		endingUpdate = Promise.resolve([
			{ id: 1n, telegram_user_id: "777", callback_url: "https://example.com/callback" },
		]);
		const database = {
			select: () => ({
				from: () => ({
					where: () => {
						queryCount++;
						return {};
					},
				}),
			}),
			update: () => ({
				set: () => ({
					where: () => {
						queryCount++;
						steps.push("update");
						return Object.assign(Promise.resolve({ rowCount: 1 }), {
							returning: () => updateAnswers.shift() ?? endingUpdate,
						});
					},
				}),
			}),
			delete: () => ({
				where: () => {
					queryCount++;
					return Promise.resolve({ rowCount: 1 });
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(database),
		} as unknown as DatabaseClient);
		logoutInvoke = vi.fn(async () => true);
		destroy = vi.fn().mockResolvedValue(undefined);
		connectAnswer = Promise.resolve();
		vi.spyOn(TelegramClientService, "create").mockImplementation(
			() =>
				({
					connect: async () => {
						await connectAnswer;
					},
					getClient: () => ({ invoke: logoutInvoke }),
					destroy,
				}) as never,
		);
		vi.mocked(SessionCallbackService.notify).mockReset();
		vi.mocked(SessionCallbackService.notify).mockImplementation(async (_url, _event, _id, _user, status) => {
			if (status === "reconnecting") return true;
			steps.push("notice");
			return endNotice;
		});
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.spyOn(console, "error").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.restoreAllMocks();
		startedHandlers.length = 0;
		(TelegramClientService as any).pool.clear();
		(TelegramClientService as any).eventHandlers.clear();
		(TelegramClientService as any).endedSessionIds.clear();
		if (originalServerName === undefined) delete process.env.SERVER_NAME;
		else process.env.SERVER_NAME = originalServerName;
	});

	it("pools a connected client without any database query after the connect", async () => {
		await reconnect();

		expect(TelegramClientService.isPooled("session-1")).toBe(true);
		expect(queryCount).toBe(0);
		expect(startedHandlers).toHaveLength(1);
	});

	it("logs a pooled client out once and leaves it unpooled when the session ends after the reconnect", async () => {
		await reconnect();

		await end();

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(logoutInvoke.mock.calls.map(([request]) => request.className)).toEqual(["updates.GetState", "auth.LogOut"]);
		expect(destroy).toHaveBeenCalledTimes(1);
		expect(startedHandlers[0].stop).toHaveBeenCalled();
	});

	it("logs a pooled client out once when the end is slow to finish and the reconnect has returned", async () => {
		const noticeAnswer = deferred<boolean>();
		endNotice = noticeAnswer.promise;
		await reconnect();

		const ending = end();
		await flushEverything();
		noticeAnswer.resolve(true);
		await ending;

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(logoutInvoke.mock.calls.map(([request]) => request.className)).toEqual(["updates.GetState", "auth.LogOut"]);
	});

	it("pools a client that finishes connecting before the end returned and then logs it out once, closes it and stops its handler", async () => {
		const updateResult = deferred<unknown[]>();
		endingUpdate = updateResult.promise;

		const ending = end();
		await flushEverything();
		await reconnect();
		expect(TelegramClientService.isPooled("session-1")).toBe(true);
		updateResult.resolve([{ id: 1n, telegram_user_id: "777", callback_url: "https://example.com/callback" }]);
		await ending;

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(logoutInvoke.mock.calls.map(([request]) => request.className)).toEqual(["updates.GetState", "auth.LogOut"]);
		expect(destroy).toHaveBeenCalledTimes(1);
		expect(startedHandlers[0].stop).toHaveBeenCalled();
		expect(closedLines()).toHaveLength(0);
	});

	it("closes a client that finishes connecting after the end returned without a logout and without pooling it", async () => {
		const connect = deferred<unknown>();
		connectAnswer = connect.promise;

		const reconnecting = reconnect();
		await flushEverything();
		await end();
		connect.resolve(undefined);
		await reconnecting;

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(destroy).toHaveBeenCalledTimes(1);
		expect(startedHandlers).toHaveLength(0);
		expect(logoutInvoke).not.toHaveBeenCalled();
		expect(closedLines()).toEqual(["[Watchdog] Session id=1 ended while reconnecting"]);
		expect(closedLines().join("")).not.toContain("session-1");
	});

	it("issues exactly one update before the notice on a normal end", async () => {
		await end();

		expect(steps.slice(0, steps.indexOf("notice") + 1)).toEqual(["update", "notice"]);
	});

	it("keeps the mark of a successful end when another end of the same session fails afterwards", async () => {
		const connect = deferred<unknown>();
		connectAnswer = connect.promise;

		const reconnecting = reconnect();
		await flushEverything();
		await end();
		updateAnswers.push(Promise.reject(new Error("database unavailable")));
		updateAnswers[0].catch(() => {});
		await expect(end()).rejects.toThrow("database unavailable");
		connect.resolve(undefined);
		await reconnecting;

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(destroy).toHaveBeenCalledTimes(1);
	});

	it("keeps the mark of a successful end when another end of the same session fails at the same time", async () => {
		const connect = deferred<unknown>();
		connectAnswer = connect.promise;
		const failingUpdate = deferred<unknown[]>();
		updateAnswers.push(failingUpdate.promise);
		failingUpdate.promise.catch(() => {});

		const reconnecting = reconnect();
		await flushEverything();
		const failingEnd = end();
		failingEnd.catch(() => {});
		await flushEverything();
		await end();
		failingUpdate.reject(new Error("database unavailable"));
		await expect(failingEnd).rejects.toThrow("database unavailable");
		connect.resolve(undefined);
		await reconnecting;

		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(destroy).toHaveBeenCalledTimes(1);
	});

	it("pools a later reconnect of a session whose end failed in the database", async () => {
		endingUpdate = Promise.reject(new Error("database unavailable"));
		endingUpdate.catch(() => {});

		await expect(end()).rejects.toThrow("database unavailable");
		await reconnect();

		expect(TelegramClientService.isPooled("session-1")).toBe(true);
		expect(destroy).not.toHaveBeenCalled();
	});

	it("pools a later reconnect of a string whose end found no active row, as a login retried with the same string needs", async () => {
		endingUpdate = Promise.resolve([]);

		await expect(end()).resolves.toBe(false);
		await reconnect();

		expect(TelegramClientService.isPooled("session-1")).toBe(true);
		expect(destroy).not.toHaveBeenCalled();
		expect(TelegramClientService.create).toHaveBeenCalledTimes(1);
	});

	it("answers that a session is reconnecting while its watchdog connects it, and that it is not once it is pooled", async () => {
		const watchdog = new TelegramSessionWatchdog();
		watchdog.start();
		try {
			const connect = deferred<unknown>();
			connectAnswer = connect.promise;

			const reconnecting = reconnect(watchdog);
			await flushEverything();

			expect(TelegramClientService.isReconnecting("session-1")).toBe(true);
			expect(TelegramClientService.isReconnecting("another-session")).toBe(false);

			connect.resolve(undefined);
			await reconnecting;

			expect(TelegramClientService.isPooled("session-1")).toBe(true);
			expect(TelegramClientService.isReconnecting("session-1")).toBe(false);
		} finally {
			watchdog.stop();
		}
	});

	it("keeps answering that a session is reconnecting after a failed attempt, until it is connected again", async () => {
		const watchdog = new TelegramSessionWatchdog();
		watchdog.start();
		try {
			connectAnswer = Promise.reject(Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" }));
			connectAnswer.catch(() => {});

			await reconnect(watchdog);

			expect(TelegramClientService.isPooled("session-1")).toBe(false);
			expect(TelegramClientService.isReconnecting("session-1")).toBe(true);
		} finally {
			watchdog.stop();
		}
	});

	it("answers that a session is not reconnecting when no watchdog runs", () => {
		expect(TelegramClientService.isReconnecting("session-1")).toBe(false);
	});
});

describe("TelegramClientService.invalidate", () => {
	it("stops the event handler before it logs out, so a logout rejected as unauthorized is not reported again", async () => {
		const handlerStopsWhenLogoutIsSent: number[] = [];
		(TelegramClientService as any).startEventHandler("session-1", { getClient: () => ({}) }, "42");
		const handler = startedHandlers[0];
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({
				invoke: vi.fn(async () => {
					handlerStopsWhenLogoutIsSent.push(handler.stop.mock.calls.length);
					throw Object.assign(new Error("RPCError 401: AUTH_KEY_UNREGISTERED"), {
						errorMessage: "AUTH_KEY_UNREGISTERED",
						code: 401,
					});
				}),
			}),
			destroy: vi.fn().mockResolvedValue(undefined),
		});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});

		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);
		warnSpy.mockRestore();

		expect(handlerStopsWhenLogoutIsSent).toEqual([1]);
		startedHandlers.length = 0;
		(TelegramClientService as any).eventHandlers.clear();
	});

	afterEach(() => {
		vi.useRealTimers();
		databaseCalls = 0;
		(TelegramClientService as any).pool.clear();
	});

	it("finishes when the logout never answers", async () => {
		vi.useFakeTimers();
		const destroy = vi.fn().mockResolvedValue(undefined);
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke: () => new Promise(() => {}) }),
			destroy,
		});
		const finished = vi.fn();

		void TelegramClientService.invalidate(
			"session-1",
			"receiving_updates_stalled",
			probeEnd,
		).then(finished);
		await vi.advanceTimersByTimeAsync(9_000);
		expect(finished).not.toHaveBeenCalled();
		expect(destroy).not.toHaveBeenCalled();
		expect(TelegramClientService.isPooled("session-1")).toBe(false);

		await vi.advanceTimersByTimeAsync(2_000);

		expect(destroy).toHaveBeenCalledTimes(1);
		expect(finished).toHaveBeenCalledWith(true);
		expect(TelegramClientService.isPooled("session-1")).toBe(false);
	});

	it("logs one line when the logout is not confirmed", async () => {
		vi.useFakeTimers();
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke: () => new Promise(() => {}) }),
			destroy: vi.fn().mockResolvedValue(undefined),
		});
		const finished = vi.fn();

		void TelegramClientService.invalidate(
			"session-1",
			"receiving_updates_stalled",
			probeEnd,
		).then(finished);
		await vi.advanceTimersByTimeAsync(11_000);

		expect(finished).toHaveBeenCalledWith(true);
		expect(warnSpy).toHaveBeenCalledTimes(1);
		expect(warnSpy).toHaveBeenCalledWith(
			"[Session] Logout not confirmed for user 42: logout timed out",
		);
		warnSpy.mockRestore();
	});

	it("finishes when the client never finishes closing", async () => {
		const destroy = vi.fn().mockReturnValue(new Promise(() => {}));
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke: vi.fn().mockResolvedValue(true) }),
			destroy,
		});

		await expect(
			TelegramClientService.invalidate("session-1", "unauthorized", probeEnd),
		).resolves.toBe(true);

		expect(destroy).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.isPooled("session-1")).toBe(false);
	});

	it("logs one line when closing the client fails", async () => {
		const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke: vi.fn().mockResolvedValue(true) }),
			destroy: vi.fn().mockRejectedValue(new Error("socket gone")),
		});

		await TelegramClientService.invalidate("session-1", "unauthorized", probeEnd);
		await Promise.resolve();

		expect(errorSpy).toHaveBeenCalledTimes(1);
		expect(errorSpy).toHaveBeenCalledWith(
			"[Session] Closing client failed for user 42: socket gone",
		);
		errorSpy.mockRestore();
	});

	it("tells Chat-X the session was removed with the reason it was given", async () => {
		await TelegramClientService.invalidate("session-1", "logout", probeEnd);

		expect(SessionCallbackService.notify).toHaveBeenCalledWith(
			"https://example.com/callback",
			"telegram_session_removed",
			"session-1",
			"42",
			"removed",
			"logout",
		);
	});

	it("logs out and destroys a client that answers", async () => {
		const destroy = vi.fn().mockResolvedValue(undefined);
		const invoke = vi.fn().mockResolvedValue(true);
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke }),
			destroy,
		});

		await expect(
			TelegramClientService.invalidate("session-1", "unauthorized", probeEnd),
		).resolves.toBe(true);

		expect(invoke).toHaveBeenCalledTimes(1);
		expect(destroy).toHaveBeenCalledTimes(1);
	});
});

describe("TelegramClientService.findSessionRecord", () => {
	const originalServerName = process.env.SERVER_NAME;

	afterEach(() => {
		vi.restoreAllMocks();
		if (originalServerName === undefined) delete process.env.SERVER_NAME;
		else process.env.SERVER_NAME = originalServerName;
	});

	it("looks the session up only among the rows of this server", async () => {
		process.env.SERVER_NAME = "server-a";
		let condition: SQL | undefined;
		let rowLimit: number | undefined;
		const queryBuilder = {
			select: () => queryBuilder,
			from: () => queryBuilder,
			where: (whereCondition: SQL) => {
				condition = whereCondition;
				return queryBuilder;
			},
			limit: (limitCount: number) => {
				rowLimit = limitCount;
				return Promise.resolve([]);
			},
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(queryBuilder),
		} as unknown as DatabaseClient);

		await TelegramClientService.findSessionRecord("session-1");

		const query = new PgDialect().sqlToQuery(condition!);
		expect(query.sql).toContain('"session_id" = $1');
		expect(query.sql).toContain('"server_name" = $2');
		expect(query.sql).toContain('"status" = $3');
		expect(query.params).toEqual(["session-1", "server-a", "active"]);
		expect(rowLimit).toBe(1);
	});
});

describe("TelegramClientService.invalidate keeps the session row", () => {
	const originalServerName = process.env.SERVER_NAME;
	const SESSION_ROW_ID = 7n;
	const callbackUrl = "https://example.com/callback";

	interface RecordedOperation {
		kind: "update" | "delete" | "notify" | "logout";
		table?: unknown;
		set?: Record<string, unknown>;
		sql?: string;
		params?: unknown[];
	}

	let operations: RecordedOperation[];
	let failDisconnectedUpdate = false;
	let returningRowQueue: Record<string, unknown>[][];

	function useRecordingDatabase(): void {
		const dialect = new PgDialect();
		const database = {
			select: () => ({
				from: () => ({
					where: () => ({ limit: () => Promise.resolve([endedSessionRow()]) }),
				}),
			}),
			update: (table: unknown) => ({
				set: (set: Record<string, unknown>) => ({
					where: (condition: SQL) => {
						const query = dialect.sqlToQuery(condition);
						operations.push({ kind: "update", table, set, sql: query.sql, params: query.params });
						const outcome =
							failDisconnectedUpdate && set.status === "disconnected"
								? Promise.reject(new Error("database unavailable"))
								: Promise.resolve({ rowCount: 1 });
						return Object.assign(outcome, {
							returning: () => Promise.resolve(returningRowQueue.shift() ?? []),
						});
					},
				}),
			}),
			delete: (table: unknown) => ({
				where: (condition: SQL) => {
					const query = dialect.sqlToQuery(condition);
					operations.push({ kind: "delete", table, sql: query.sql, params: query.params });
					return Promise.resolve({ rowCount: 1 });
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(database),
		} as unknown as DatabaseClient);
	}

	function endedSessionRow(): Record<string, unknown> {
		return { id: SESSION_ROW_ID, telegram_user_id: "42", callback_url: callbackUrl };
	}

	function poolClient() {
		const invoke = vi.fn().mockResolvedValue(true);
		const destroy = vi.fn().mockResolvedValue(undefined);
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke }),
			destroy,
		});
		return { invoke, destroy };
	}

	function statusUpdates(status: string) {
		return operations.filter(
			(operation) =>
				operation.kind === "update" &&
				operation.table === telegramSessions &&
				operation.set?.status === status,
		);
	}

	beforeEach(() => {
		process.env.SERVER_NAME = "server-a";
		failDisconnectedUpdate = false;
		operations = [];
		returningRowQueue = [[endedSessionRow()]];
		useRecordingDatabase();
		vi.mocked(SessionCallbackService.notify).mockReset();
		vi.mocked(SessionCallbackService.notify).mockImplementation(async () => {
			operations.push({ kind: "notify" });
			return true;
		});
	});

	afterEach(() => {
		vi.restoreAllMocks();
		(TelegramClientService as any).pool.clear();
		if (originalServerName === undefined) delete process.env.SERVER_NAME;
		else process.env.SERVER_NAME = originalServerName;
	});

	it("marks only the active session of this server as disconnecting with the reason", async () => {
		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		const [firstOperation] = operations;
		expect(firstOperation.kind).toBe("update");
		expect(firstOperation.table).toBe(telegramSessions);
		expect(firstOperation.set).toMatchObject({
			status: "disconnecting",
			disconnect_reason: "SESSION_REVOKED",
		});
		expect(firstOperation.sql).toContain('"session_id" =');
		expect(firstOperation.sql).toContain('"server_name" =');
		expect(firstOperation.sql).toContain('"status" =');
		expect(firstOperation.params).toEqual(["session-1", "server-a", "active"]);
	});

	it("never deletes the session row", async () => {
		poolClient();

		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		expect(
			operations.filter((operation) => operation.kind === "delete" && operation.table === telegramSessions),
		).toHaveLength(0);
	});

	it("deletes the tenant state of the ended session but keeps its messages", async () => {
		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		const deletes = operations.filter((operation) => operation.kind === "delete");
		expect(deletes.map((operation) => operation.table)).toEqual([tenantMessageState]);
		expect(deletes[0].params).toEqual([SESSION_ROW_ID]);
	});

	it("logs out once and destroys the client when the session is pooled", async () => {
		const { invoke, destroy } = poolClient();

		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		expect(invoke).toHaveBeenCalledTimes(1);
		expect(destroy).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.isPooled("session-1")).toBe(false);
	});

	it("tries no logout when the session is not pooled but still deletes its tenant state and tells Chat-X", async () => {
		await TelegramClientService.invalidate("session-1", "unreachable", probeEnd);

		expect(operations.some((operation) => operation.kind === "delete")).toBe(true);
		expect(SessionCallbackService.notify).toHaveBeenCalledTimes(1);
	});

	it("writes the database first, then tells Chat-X once, then marks the row disconnected", async () => {
		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		const order = operations.map((operation) =>
			operation.kind === "update" ? `update:${String(operation.set?.status)}` : operation.kind,
		);
		expect(order[0]).toBe("update:disconnecting");
		expect(order[1]).toBe("notify");
		expect(order.filter((step) => step === "notify")).toHaveLength(1);
		expect(order.indexOf("update:disconnected")).toBeGreaterThan(order.indexOf("notify"));
	});

	it("tells Chat-X right after the row is marked disconnecting, before the logout and before the tenant state is deleted", async () => {
		const invoke = vi.fn(async () => {
			operations.push({ kind: "logout" });
			return true;
		});
		(TelegramClientService as any).pool.set("session-1", {
			getClient: () => ({ invoke }),
			destroy: vi.fn().mockResolvedValue(undefined),
		});
		let pooledWhileNoticeIsSent: boolean | undefined;
		vi.mocked(SessionCallbackService.notify).mockImplementation(async () => {
			pooledWhileNoticeIsSent = TelegramClientService.isPooled("session-1");
			operations.push({ kind: "notify" });
			return true;
		});

		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd);

		const order = operations.map((operation) =>
			operation.kind === "update" ? `update:${String(operation.set?.status)}` : operation.kind,
		);
		expect(pooledWhileNoticeIsSent).toBe(false);
		expect(order[0]).toBe("update:disconnecting");
		expect(order[1]).toBe("notify");
		expect(order.indexOf("logout")).toBeGreaterThan(order.indexOf("notify"));
		for (let position = 0; position < order.length; position++) {
			if (order[position] === "delete") expect(position).toBeGreaterThan(order.indexOf("logout"));
		}
		expect(order.filter((step) => step === "delete")).toHaveLength(1);
	});

	it("still logs out, closes the client and deletes the tenant state when the end notice cannot be recorded, and answers true", async () => {
		failDisconnectedUpdate = true;
		const { invoke, destroy } = poolClient();
		const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});

		await expect(
			TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd),
		).resolves.toBe(true);

		expect(invoke).toHaveBeenCalledTimes(1);
		expect(destroy).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.isPooled("session-1")).toBe(false);
		expect(operations.filter((operation) => operation.kind === "delete")).toHaveLength(1);
		expect(statusUpdates("disconnected")).toHaveLength(1);
		expect(errorSpy).toHaveBeenCalledTimes(1);
		expect(String(errorSpy.mock.calls[0][0])).toContain("id=7");
		expect(String(errorSpy.mock.calls[0][0])).toContain("database unavailable");
	});

	it("does nothing and answers false when no active session of this server matches", async () => {
		returningRowQueue = [[]];
		const { invoke, destroy } = poolClient();

		await expect(
			TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd),
		).resolves.toBe(false);

		expect(operations).toHaveLength(1);
		expect(invoke).not.toHaveBeenCalled();
		expect(destroy).not.toHaveBeenCalled();
		expect(SessionCallbackService.notify).not.toHaveBeenCalled();
	});

	it("logs out once and tells Chat-X once when two ends of the same session happen at the same time", async () => {
		returningRowQueue = [[endedSessionRow()], []];
		const { invoke } = poolClient();

		const [firstResult, secondResult] = await Promise.all([
			TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd),
			TelegramClientService.invalidate("session-1", "logout", probeEnd),
		]);

		expect([firstResult, secondResult]).toEqual([true, false]);
		expect(invoke).toHaveBeenCalledTimes(1);
		expect(SessionCallbackService.notify).toHaveBeenCalledTimes(1);
	});

	it("leaves the row disconnecting when Chat-X does not accept the callback", async () => {
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(false);

		await expect(
			TelegramClientService.invalidate("session-1", "SESSION_REVOKED", probeEnd),
		).resolves.toBe(true);

		expect(statusUpdates("disconnecting")).toHaveLength(1);
		expect(statusUpdates("disconnected")).toHaveLength(0);
	});

	it.each([
		["logout", "telegram_session_removed"],
		["SESSION_REVOKED", "telegram_session_disconnected"],
		["unreachable", "telegram_session_disconnected"],
	])("sends one %s end as %s and no other lifecycle event", async (reason, expectedEvent) => {
		await TelegramClientService.invalidate("session-1", reason, probeEnd);

		expect(SessionCallbackService.notify).toHaveBeenCalledTimes(1);
		expect(vi.mocked(SessionCallbackService.notify).mock.calls[0][1]).toBe(expectedEvent);
		expect(vi.mocked(SessionCallbackService.notify).mock.calls[0][5]).toBe(reason);
	});
});

describe("TelegramClientService.invalidate with an undelivered message", () => {
	const callbackUrl = "https://example.com/callback";
	let steps: string[];
	let messageRows: { id: bigint; raw_payload: string; status: string; delivery_retry_count: number }[];

	beforeEach(() => {
		vi.mocked(DeliveryDispatcher.flush).mockRestore();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.spyOn(console, "error").mockImplementation(() => {});
		steps = [];
		messageRows = [{ id: 3n, raw_payload: '{"text":"held"}', status: "delivery_failed", delivery_retry_count: 5 }];
		const database = {
			select: () => ({
				from: () => ({
					where: () =>
						Object.assign(Promise.resolve([{ count: messageRows.length }]), {
							orderBy: () => ({ limit: () => Promise.resolve(messageRows.slice(0, 1)) }),
						}),
				}),
			}),
			update: (table: unknown) => ({
				set: (set: Record<string, unknown>) => ({
					where: () => {
						if (table === telegramSessions) steps.push(`session:${String(set.status)}`);
						return Object.assign(Promise.resolve({ rowCount: 1 }), {
							returning: () =>
								Promise.resolve([{ id: 7n, telegram_user_id: "42", callback_url: callbackUrl }]),
						});
					},
				}),
			}),
			delete: (table: unknown) => ({
				where: () => {
					if (table === messages) messageRows.shift();
					return Promise.resolve({ rowCount: 1 });
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(database),
		} as unknown as DatabaseClient);
		vi.mocked(SessionCallbackService.notify).mockReset();
		vi.mocked(SessionCallbackService.notify).mockImplementation(async () => {
			steps.push("end notice");
			return true;
		});
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	function callbackAnswers(ok: boolean): void {
		vi.stubGlobal(
			"fetch",
			vi.fn(async (_url: string, options: { body: string }) => {
				steps.push(`post:${options.body}`);
				return { ok, status: ok ? 200 : 503, statusText: ok ? "OK" : "Service Unavailable" };
			}),
		);
	}

	it("keeps the message and sends no end notice while the callback fails", async () => {
		callbackAnswers(false);

		await expect(TelegramClientService.invalidate("session-1", "logout", { trigger: "logout" })).resolves.toBe(true);

		expect(messageRows.map((row) => row.id)).toEqual([3n]);
		expect(steps).toEqual(["session:disconnecting", 'post:{"text":"held"}']);
	});

	it("delivers the message before the end notice, then marks the session disconnected", async () => {
		callbackAnswers(true);

		await TelegramClientService.invalidate("session-1", "logout", { trigger: "logout" });

		expect(messageRows).toEqual([]);
		expect(steps).toEqual([
			"session:disconnecting",
			'post:{"text":"held"}',
			"end notice",
			"session:disconnected",
		]);
	});
});

describe("TelegramClientService.invalidate end log line", () => {
	const SESSION_ROW_ID = 7n;
	const sessionString = "secret-session-string-5b2e";
	let returningRows: Record<string, unknown>[];

	beforeEach(() => {
		returningRows = [
			{ id: SESSION_ROW_ID, telegram_user_id: "42", callback_url: "https://example.com/callback" },
		];
		const database = {
			update: () => ({
				set: () => ({
					where: () =>
						Object.assign(Promise.resolve({ rowCount: 1 }), {
							returning: () => Promise.resolve(returningRows),
						}),
				}),
			}),
			delete: () => ({ where: () => Promise.resolve({ rowCount: 1 }) }),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(database),
		} as unknown as DatabaseClient);
		vi.mocked(SessionCallbackService.notify).mockReset();
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(true);
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	function endLines(logSpy: ReturnType<typeof vi.spyOn>): string[] {
		return logSpy.mock.calls
			.map(([line]) => String(line))
			.filter((line) => line.includes("disconnected reason="));
	}

	it("writes one line with the row id, the user, the reason, the trigger, the failing time and the full error", async () => {
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.invalidate(sessionString, "SESSION_REVOKED", {
			trigger: "probe",
			failingSince: "2026-11-27T10:00:00.000Z",
			error: new Error("RPCError 401: SESSION_REVOKED (caused by updates.GetState)"),
		});

		expect(endLines(logSpy)).toEqual([
			"[Session] Session id=7 user=42 disconnected reason=SESSION_REVOKED trigger=probe failingSince=2026-11-27T10:00:00.000Z error=RPCError 401: SESSION_REVOKED (caused by updates.GetState)",
		]);
	});

	it("never writes the session string or a line break when the end error is a database error", async () => {
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.invalidate("session-1", "SESSION_REVOKED", {
			trigger: "reconnect",
			error: new DrizzleQueryError(
				'select "id" from "telegram_sessions" where "session_id" = $1',
				[sessionString],
				new Error("connect ECONNREFUSED 10.0.0.1:5432"),
			),
		});

		const lines = endLines(logSpy);
		expect(lines).toHaveLength(1);
		expect(lines[0]).toContain("error=connect ECONNREFUSED 10.0.0.1:5432");
		expect(lines[0]).not.toContain(sessionString);
		expect(lines[0]).not.toContain(String.fromCharCode(10));
	});

	it("writes none for the failing time and the error when the caller has none", async () => {
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.invalidate(sessionString, "logout", { trigger: "logout" });

		expect(endLines(logSpy)).toEqual([
			"[Session] Session id=7 user=42 disconnected reason=logout trigger=logout failingSince=none error=none",
		]);
	});

	it("never writes the session string", async () => {
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});

		await TelegramClientService.invalidate(sessionString, "unreachable", {
			trigger: "reconnect",
			error: new Error("connect ECONNREFUSED"),
		});

		expect(endLines(logSpy)).toHaveLength(1);
		expect(JSON.stringify(logSpy.mock.calls)).not.toContain(sessionString);
	});

	it("writes no line when no active session matched", async () => {
		returningRows = [];
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.invalidate(sessionString, "SESSION_REVOKED", probeEnd);

		expect(endLines(logSpy)).toHaveLength(0);
	});

	it("writes one line even when Chat-X does not accept the callback", async () => {
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(false);
		const logSpy = vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.invalidate(sessionString, "SESSION_REVOKED", probeEnd);

		expect(endLines(logSpy)).toHaveLength(1);
	});
});

describe("TelegramClientService.restoreFromDatabase", () => {
	const originalServerName = process.env.SERVER_NAME;

	afterEach(() => {
		vi.restoreAllMocks();
		if (originalServerName === undefined) delete process.env.SERVER_NAME;
		else process.env.SERVER_NAME = originalServerName;
	});

	it("selects only the active rows of this server, so an ended row is never restored", async () => {
		process.env.SERVER_NAME = "server-a";
		let condition: SQL | undefined;
		const queryBuilder = {
			select: () => queryBuilder,
			from: () => queryBuilder,
			where: (whereCondition: SQL) => {
				condition = whereCondition;
				return Promise.resolve([]);
			},
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(queryBuilder),
		} as unknown as DatabaseClient);

		await TelegramClientService.restoreFromDatabase();

		const query = new PgDialect().sqlToQuery(condition!);
		expect(query.sql).toContain('"status" =');
		expect(query.params).toEqual(["active", "server-a"]);
	});
});

describe("TelegramClientService.restoreFromDatabase on startup", () => {
	const originalServerName = process.env.SERVER_NAME;

	afterEach(() => {
		vi.restoreAllMocks();
		(TelegramClientService as any).pool.clear();
		(TelegramClientService as any).eventHandlers.clear();
		startedHandlers.length = 0;
		if (originalServerName === undefined) delete process.env.SERVER_NAME;
		else process.env.SERVER_NAME = originalServerName;
	});

	it("restores healthy active rows and sends no callback", async () => {
		process.env.SERVER_NAME = "server-a";
		vi.mocked(SessionCallbackService.notify).mockClear();
		const queryBuilder = {
			select: () => queryBuilder,
			from: () => queryBuilder,
			where: () =>
				Promise.resolve([
					{ session_id: "session-1", telegram_user_id: "42" },
					{ session_id: "session-2", telegram_user_id: "43" },
				]),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(queryBuilder),
		} as unknown as DatabaseClient);
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue({ getClient: () => ({}) } as never);
		vi.spyOn(console, "log").mockImplementation(() => {});

		await TelegramClientService.restoreFromDatabase();

		expect(TelegramClientService.isPooled("session-1")).toBe(true);
		expect(TelegramClientService.isPooled("session-2")).toBe(true);
		expect(SessionCallbackService.notify).not.toHaveBeenCalled();
	});
});

describe("TelegramClientService.notifySessionEnded", () => {
	const statusUpdates: Record<string, unknown>[] = [];
	beforeEach(() => {
		statusUpdates.length = 0;
		vi.mocked(SessionCallbackService.notify).mockReset();
		const database = {
			update: () => ({
				set: (set: Record<string, unknown>) => ({
					where: () => {
						statusUpdates.push(set);
						return Promise.resolve({ rowCount: 1 });
					},
				}),
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: (operation: (database: unknown) => unknown) => operation(database),
		} as unknown as DatabaseClient);
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("marks the row disconnected once Chat-X accepts the callback", async () => {
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(true);

		await expect(
			TelegramClientService.notifySessionEnded("session-1", 7n, "https://example.com/callback", "42", "SESSION_REVOKED"),
		).resolves.toBe(true);

		expect(SessionCallbackService.notify).toHaveBeenCalledWith(
			"https://example.com/callback",
			"telegram_session_disconnected",
			"session-1",
			"42",
			"disconnected",
			"SESSION_REVOKED",
		);
		expect(statusUpdates).toEqual([expect.objectContaining({ status: "disconnected" })]);
	});

	it("replaces the session string with its sha256 hash in the same update that marks the row disconnected", async () => {
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(true);

		await TelegramClientService.notifySessionEnded("session-1", 7n, "https://example.com/callback", "42", "SESSION_REVOKED");

		expect(statusUpdates).toEqual([
			{
				status: "disconnected",
				session_id: createHash("sha256").update("session-1", "utf8").digest("hex"),
			},
		]);
	});

	it("leaves the row as it is when Chat-X does not accept the callback", async () => {
		vi.mocked(SessionCallbackService.notify).mockResolvedValue(false);

		await expect(
			TelegramClientService.notifySessionEnded("session-1", 7n, "https://example.com/callback", "42", "SESSION_REVOKED"),
		).resolves.toBe(false);

		expect(statusUpdates).toHaveLength(0);
	});
});

describe("TelegramClientService connection state", () => {
	function serviceWithConnection(connection: { connected: boolean | undefined; lifecycle?: string }): TelegramClientService {
		const sender = connection.lifecycle === undefined ? undefined : { lifecycle: connection.lifecycle };
		return Object.assign(Object.create(TelegramClientService.prototype), {
			client: { connected: connection.connected, _sender: sender },
		}) as TelegramClientService;
	}

	it("sees a dead connection when the library sender says dead", () => {
		expect(serviceWithConnection({ connected: false, lifecycle: "dead" }).isConnectionDead()).toBe(true);
	});

	it.each(["connected", "connecting", "reconnecting", "disconnected"])(
		"does not see a dead connection while the library sender is %s",
		(lifecycle) => {
			expect(serviceWithConnection({ connected: lifecycle === "connected", lifecycle }).isConnectionDead()).toBe(false);
		},
	);

	it("does not see a dead connection when the client has no sender yet", () => {
		expect(serviceWithConnection({ connected: undefined }).isConnectionDead()).toBe(false);
	});

	it("is connected when the library says connected", () => {
		expect(serviceWithConnection({ connected: true, lifecycle: "connected" }).isConnected()).toBe(true);
	});

	it.each([
		["reconnecting", false],
		["disconnected", false],
		["dead", false],
	])("is not connected while the library sender is %s", (lifecycle, connected) => {
		expect(serviceWithConnection({ connected, lifecycle }).isConnected()).toBe(false);
	});

	it("is not connected when the client has no sender yet", () => {
		expect(serviceWithConnection({ connected: undefined }).isConnected()).toBe(false);
	});
});

describe("TelegramClientService.create", () => {
	const originalApiId = process.env.TELEGRAM_API_ID;
	const originalApiHash = process.env.TELEGRAM_API_HASH;

	afterEach(() => {
		(TelegramClientService as any).pool.clear();
		if (originalApiId === undefined) delete process.env.TELEGRAM_API_ID;
		else process.env.TELEGRAM_API_ID = originalApiId;
		if (originalApiHash === undefined) delete process.env.TELEGRAM_API_HASH;
		else process.env.TELEGRAM_API_HASH = originalApiHash;
	});

	it("builds a client for the session without connecting it", () => {
		process.env.TELEGRAM_API_ID = "12345";
		process.env.TELEGRAM_API_HASH = "hash";

		const client = TelegramClientService.create("");

		expect(client).toBeInstanceOf(TelegramClientService);
		expect(client.isConnected()).toBe(false);
	});

	it("throws when the Telegram API credentials are not set", () => {
		delete process.env.TELEGRAM_API_ID;
		delete process.env.TELEGRAM_API_HASH;

		expect(() => TelegramClientService.create("")).toThrow(
			"TELEGRAM_API_ID and TELEGRAM_API_HASH must be set in environment variables",
		);
	});

	it("is used by initialize to connect a new client and destroy it when the connect fails", async () => {
		process.env.TELEGRAM_API_ID = "12345";
		process.env.TELEGRAM_API_HASH = "hash";
		const connectError = new Error("connect ECONNREFUSED");
		const createdClient = {
			connect: vi.fn().mockRejectedValue(connectError),
			destroy: vi.fn().mockResolvedValue(undefined),
		};
		const create = vi.spyOn(TelegramClientService, "create").mockReturnValue(createdClient as never);

		await expect(TelegramClientService.initialize("session-1")).rejects.toBe(connectError);

		expect(create).toHaveBeenCalledWith("session-1");
		expect(createdClient.destroy).toHaveBeenCalledTimes(1);
		create.mockRestore();
	});

	it("is not used by initialize when the session is pooled", async () => {
		const pooledClient = { connect: vi.fn() };
		(TelegramClientService as any).pool.set("session-1", pooledClient);
		const create = vi.spyOn(TelegramClientService, "create");

		await expect(TelegramClientService.initialize("session-1")).resolves.toBe(pooledClient);

		expect(create).not.toHaveBeenCalled();
		expect(pooledClient.connect).not.toHaveBeenCalled();
		create.mockRestore();
	});
});

describe("TelegramClientService logging identity", () => {
	afterEach(() => {
		vi.unstubAllEnvs();
		vi.restoreAllMocks();
		(TelegramClientService as any).pool.clear();
		(TelegramClientService as any).eventHandlers.clear();
		startedHandlers.length = 0;
	});

	it("gives the teleproto client the promoting logger, labelled with the account once pooled", async () => {
		vi.stubEnv("TELEGRAM_API_ID", "1");
		vi.stubEnv("TELEGRAM_API_HASH", "hash");
		const { TelegramClient } = await import("teleproto");
		vi.spyOn(TelegramClient.prototype, "connect").mockResolvedValue(true);
		const { TelegramLogger } = await import("../../src/telegram/TelegramLogger");

		const log = vi.spyOn(console, "log").mockImplementation(() => {});
		const floodLine = "Sleeping for 3s on flood wait (Caused by messages.SendMedia)";

		const client = await TelegramClientService.initialize("");
		const logger = client.getClient().logger as InstanceType<typeof TelegramLogger>;
		expect(logger).toBeInstanceOf(TelegramLogger);
		expect(TelegramClientService.telegramUserIdOf("session-x")).toBeUndefined();
		logger.info(floodLine);

		TelegramClientService.addToPool("session-x", client, "42");
		logger.info(floodLine);

		const lines = log.mock.calls.map(([line]) => String(line)).filter((line) => line.includes("flood wait"));
		expect(lines).toHaveLength(2);
		expect(lines[0]).not.toContain("user=");
		expect(lines[1]).toContain(`user=42 ${floodLine}`);
		expect(TelegramClientService.telegramUserIdOf("session-x")).toBe("42");
	});
});
