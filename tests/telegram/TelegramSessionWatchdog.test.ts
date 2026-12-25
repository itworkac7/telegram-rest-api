import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from "vitest";
import { Api, errors } from "teleproto";
import { PgDialect } from "drizzle-orm/pg-core";
import { DrizzleQueryError } from "drizzle-orm";
import type { SQL } from "drizzle-orm";
import { inspect } from "node:util";

vi.hoisted(() => {
	process.env.SERVER_NAME = "test-server";
});

const sessionRows: Record<string, unknown>[] = [];
const recordedConditions: SQL[] = [];
const databaseUpdate = vi.fn();
let pendingLookupFailures = 0;
let lookupFailure: Error = new Error("database unavailable");

function applyUpdateToRows(values: Record<string, unknown>, condition: SQL): void {
	const { params } = new PgDialect().sqlToQuery(condition);
	for (const row of sessionRows) {
		if (params.includes(row.session_id as never) || params.includes(row.id as never)) {
			Object.assign(row, values);
		}
	}
}

vi.mock("../../src/database/DatabaseClient", () => ({
	DatabaseClient: {
		getInstance: () => ({
			execute: (operation?: (database: unknown) => unknown) => {
				const queryBuilder: Record<string, unknown> = {
					select: () => queryBuilder,
					from: () => queryBuilder,
					limit: () => queryBuilder,
					where: (condition: SQL) => {
						recordedConditions.push(condition);
						return queryBuilder;
					},
					returning: () => queryBuilder,
					update: () => ({
						set: (values: Record<string, unknown>) => ({
							where: (condition: SQL) => {
								databaseUpdate(values, condition);
								applyUpdateToRows(values, condition);
								return queryBuilder;
							},
						}),
					}),
				};
				try {
					operation?.(queryBuilder);
				} catch {}
				if (pendingLookupFailures > 0) {
					pendingLookupFailures--;
					return Promise.reject(lookupFailure);
				}
				return Promise.resolve(sessionRows);
			},
		}),
	},
}));

vi.mock("../../src/services/SessionCallbackService", () => ({
	SessionCallbackService: { notify: vi.fn() },
}));

vi.mock("../../src/telegram/TelegramClientService", () => ({
	TelegramClientService: {
		getPooledSessionIds: vi.fn(),
		getFromPool: vi.fn(),
		invalidate: vi.fn(),
		notifySessionEnded: vi.fn(),
		hasEnded: vi.fn(),
		sessionProblemListener: undefined,
		isReconnecting: () => false,
		create: vi.fn(),
		addToPool: vi.fn(),
		removeFromPool: vi.fn(),
	},
}));

import { SessionCallbackService } from "../../src/services/SessionCallbackService";
import { TelegramClientService } from "../../src/telegram/TelegramClientService";
import { TelegramSessionWatchdog } from "../../src/telegram/TelegramSessionWatchdog";
import { EventHandler } from "../../src/telegram/EventHandler";
import { TelegramUtils } from "../../src/telegram/TelegramUtils";

interface FakeSession {
	serverPosition: number;
	localPosition: number | undefined;
	probeError: Error | undefined;
	connected: boolean;
	connectionDead: boolean;
	probeCount: number;
	probeDelayMs: number | undefined;
	catchUp: () => Promise<void>;
	connect: Mock<(...connectArguments: unknown[]) => Promise<void>>;
	destroy: Mock<(...destroyArguments: unknown[]) => Promise<void>>;
	client: ReturnType<typeof fakeClientOf>;
}

const sessions = new Map<string, FakeSession>();

function addSession(
	sessionId: string,
	serverPosition: number,
	localPosition: number | undefined,
): FakeSession {
	const session = {
		serverPosition,
		localPosition,
		probeError: undefined,
		connected: true,
		connectionDead: false,
		probeCount: 0,
		catchUp: vi.fn(async () => {}),
		connect: vi.fn(async () => {
			session.connectionDead = false;
			session.connected = true;
		}),
		destroy: vi.fn(async () => {}),
	} as unknown as FakeSession;
	session.client = fakeClientOf(session);
	sessions.set(sessionId, session);
	sessionRows.push({
		id: BigInt(sessionRows.length + 1),
		session_id: sessionId,
		telegram_user_id: `user-${sessionId}`,
		callback_url: `https://example.com/${sessionId}`,
		status: "active",
	});
	return session;
}

function fakeClientOf(session: FakeSession) {
	return {
		isConnectionDead: () => session.connectionDead,
		isConnected: () => session.connected && !session.connectionDead,
		connect: (...connectArguments: unknown[]) => session.connect(...connectArguments),
		destroy: (...destroyArguments: unknown[]) => session.destroy(...destroyArguments),
		getClient: () => ({
			connected: session.connected,
			invoke: async () => {
				session.probeCount++;
				if (session.probeDelayMs) {
					await new Promise((resolve) => setTimeout(resolve, session.probeDelayMs));
				}
				if (session.probeError) throw session.probeError;
				if (session.connectionDead || !session.connected) {
					throw new Error("Cannot send requests while disconnected. Please reconnect.");
				}
				return new Api.updates.State({
					pts: session.serverPosition,
					qts: 0,
					date: 0,
					seq: 0,
					unreadCount: 0,
				});
			},
			catchUp: () => session.catchUp(),
			updateManager: {
				state:
					session.localPosition === undefined
						? undefined
						: { pts: session.localPosition },
			},
		}),
	};
}

const notify = vi.mocked(SessionCallbackService.notify);
const invalidate = vi.mocked(TelegramClientService.invalidate);

const MINUTE_MS = 60_000;

function runTick(watchdog: TelegramSessionWatchdog): Promise<void> {
	return (watchdog as unknown as { tick: () => Promise<void> }).tick();
}

async function flushReconnects(): Promise<void> {
	await vi.advanceTimersByTimeAsync(0);
}

async function tickAfter(watchdog: TelegramSessionWatchdog, minutes: number) {
	await vi.advanceTimersByTimeAsync(minutes * MINUTE_MS);
	await runTick(watchdog);
}

async function stallPastItsReconnect(watchdog: TelegramSessionWatchdog) {
	await tickAfter(watchdog, 0);
	await tickAfter(watchdog, 5);
	await tickAfter(watchdog, 1);
	await tickAfter(watchdog, 5);
}

function logLinesContaining(spy: ReturnType<typeof vi.spyOn>, text: string) {
	return spy.mock.calls.filter(([line]) => String(line).includes(text));
}

function prepareWatchdogEnvironment(): void {
	vi.useFakeTimers();
	vi.clearAllMocks();
	sessions.clear();
	sessionRows.length = 0;
	recordedConditions.length = 0;
	pendingLookupFailures = 0;
	lookupFailure = new Error("database unavailable");
	vi.spyOn(console, "log").mockImplementation(() => {});
	vi.spyOn(console, "error").mockImplementation(() => {});
	vi.mocked(TelegramClientService.getPooledSessionIds).mockImplementation(() => [
		...sessions.keys(),
	]);
	vi.mocked(TelegramClientService.getFromPool).mockImplementation(
		(sessionId: string) => sessions.get(sessionId)?.client as never,
	);
	vi.mocked(TelegramClientService.create).mockImplementation(
		(sessionId: string) => sessions.get(sessionId)?.client as never,
	);
	notify.mockResolvedValue(true);
	invalidate.mockResolvedValue(true);
	vi.mocked(TelegramClientService.notifySessionEnded).mockResolvedValue(true);
	vi.mocked(TelegramClientService.hasEnded).mockReturnValue(false);
}

function databaseFailure(sessionString: string): DrizzleQueryError {
	return new DrizzleQueryError(
		'update "telegram_sessions" set "status" = $1 where "session_id" = $2',
		["disconnecting", sessionString],
		new Error("connect ECONNREFUSED 10.0.0.1:5432"),
	);
}

function everythingLogged(): string {
	return inspect(
		[console.log, console.warn, console.error].map((method) => vi.mocked(method).mock.calls),
		{ depth: 8 },
	);
}

function expectHandedOverToReconnect(sessionId: string): void {
	const session = sessions.get(sessionId)!;
	expect(invalidate).not.toHaveBeenCalled();
	expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith(sessionId, session.client);
	expect(session.destroy).toHaveBeenCalled();
}

describe("TelegramSessionWatchdog stalled sessions", () => {
	let watchdog: TelegramSessionWatchdog;
	let warnSpy: ReturnType<typeof vi.spyOn>;

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("never flags a session whose position matches the server", async () => {
		addSession("quiet", 100, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 10);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("reconnects a session after five minutes behind the server instead of ending it", async () => {
		addSession("stalled", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 4);
		expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

		await tickAfter(watchdog, 1);

		expectHandedOverToReconnect("stalled");
		expect(notify).not.toHaveBeenCalled();
		expect(
			logLinesContaining(
				warnSpy,
				"[Watchdog] Session user=user-stalled stopped receiving updates for 300s (local pts=100, server pts=500) — reconnecting once because of a stall",
			),
		).toHaveLength(1);
	});

	it("resets the stall timer when the local position moves", async () => {
		const session = addSession("catching-up", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 4);
		session.localPosition = 101;
		await tickAfter(watchdog, 1);
		await tickAfter(watchdog, 4);
		expect(invalidate).not.toHaveBeenCalled();

		await tickAfter(watchdog, 1);

		expectHandedOverToReconnect("catching-up");
	});

	it("skips a session without update state", async () => {
		addSession("no-state", 500, undefined);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 10);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("does not evaluate a session whose probe started failing while behind", async () => {
		const session = addSession("probe-failed", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 4);
		session.probeError = new Error("authorization probe timed out");
		for (let minute = 0; minute < 4; minute++) await tickAfter(watchdog, 1);

		expect(invalidate).not.toHaveBeenCalledWith(
			"probe-failed",
			"receiving_updates_stalled",
			expect.anything(),
		);
		expect(notify).not.toHaveBeenCalledWith(
			expect.anything(),
			expect.anything(),
			"probe-failed",
			expect.anything(),
			expect.anything(),
			"receiving_updates_stalled",
		);
	});

	it("restarts the stall clock after failed probes", async () => {
		const session = addSession("probe-failed", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 4);
		session.probeError = new Error("authorization probe timed out");
		for (let minute = 0; minute < 3; minute++) await tickAfter(watchdog, 1);
		session.probeError = undefined;
		await tickAfter(watchdog, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await tickAfter(watchdog, 5);

		expectHandedOverToReconnect("probe-failed");
	});

	it("reconnects the one stalled session among healthy ones", async () => {
		addSession("stalled", 500, 100);
		for (const sessionId of ["healthy-one", "healthy-two", "healthy-three"]) {
			addSession(sessionId, 100, 100);
		}

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 5);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("stalled");
	});

	it("disconnects nobody when sessions fall behind on different ticks and most are behind", async () => {
		const sessionIds = Array.from({ length: 10 }, (_, index) => `session-${index}`);
		const fakeSessions = sessionIds.map((sessionId) => addSession(sessionId, 100, 100));
		const fallBehind = (from: number, to: number) => {
			for (const fakeSession of fakeSessions.slice(from, to)) fakeSession.serverPosition = 500;
		};

		fallBehind(0, 3);
		await tickAfter(watchdog, 0);
		fallBehind(3, 6);
		await tickAfter(watchdog, 1);
		fallBehind(6, 10);
		await tickAfter(watchdog, 1);
		for (let minute = 0; minute < 8; minute++) await tickAfter(watchdog, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
		expect(
			logLinesContaining(warnSpy, "sessions stopped receiving updates"),
		).toHaveLength(1);
	});

	it("asks a session that falls behind to catch up once", async () => {
		const session = addSession("behind", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 1);
		await tickAfter(watchdog, 1);

		expect(session.catchUp).toHaveBeenCalledTimes(1);
	});

	it("keeps a session whose catch-up brings it level with the server", async () => {
		const session = addSession("recovering", 500, 100);
		session.catchUp = vi.fn(async () => {
			session.localPosition = 500;
		});

		await tickAfter(watchdog, 0);
		for (let minute = 0; minute < 6; minute++) await tickAfter(watchdog, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("reconnects a session that is still behind five minutes after the catch-up request", async () => {
		const session = addSession("hung", 500, 100);
		session.catchUp = vi.fn(() => new Promise<void>(() => {}));

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 5);

		expect(session.catchUp).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("hung");
	});

	it("notes in the log that the watchdog asks a lagging session to catch up, at most once per ten minutes", async () => {
		const session = addSession("behind", 500, 100);

		for (let minute = 0; minute <= 30; minute++) {
			session.localPosition = 100 + minute;
			await tickAfter(watchdog, minute === 0 ? 0 : 1);
		}

		const lines = logLinesContaining(warnSpy, "is behind the server");
		expect(lines).toHaveLength(4);
		expect(lines[0][0]).toBe(
			"[Watchdog] Session user=user-behind is behind the server (local pts=100, server pts=500) — requesting catch-up",
		);
	});

	it("still handles a confirmed stall when the lookup for the catch-up log line fails", async () => {
		addSession("stalled", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 4);
		addSession("just-fell-behind", 500, 100);
		pendingLookupFailures = 1;
		await tickAfter(watchdog, 1);

		expectHandedOverToReconnect("stalled");
	});

	it("logs no catch-up line for a session that never falls behind", async () => {
		addSession("quiet", 100, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 10);

		expect(logLinesContaining(warnSpy, "is behind the server")).toHaveLength(0);
	});

	it("disconnects nobody when failed probes hide how many sessions are affected", async () => {
		const fakeSessions = Array.from({ length: 10 }, (_, index) =>
			addSession(`session-${index}`, 500, 100),
		);

		await tickAfter(watchdog, 0);
		for (const fakeSession of fakeSessions.slice(0, 6)) {
			fakeSession.probeError = new Error("authorization probe timed out");
		}
		for (let minute = 0; minute < 5; minute++) await tickAfter(watchdog, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
		expect(
			logLinesContaining(warnSpy, "sessions stopped receiving updates"),
		).toHaveLength(1);
	});

	it("logs once that a stalled session has no session record", async () => {
		addSession("orphan", 500, 100);
		sessionRows.length = 0;

		await tickAfter(watchdog, 0);
		for (let minute = 0; minute < 7; minute++) await tickAfter(watchdog, 1);

		expect(
			logLinesContaining(
				warnSpy,
				"[Watchdog] Stalled session has no session record — cannot notify or revoke",
			),
		).toHaveLength(1);
		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("forgets the log limits of a session that left the pool", async () => {
		const session = addSession("stalled", 500, 100);
		notify.mockResolvedValue(false);

		await stallPastItsReconnect(watchdog);
		await tickAfter(watchdog, 1);
		sessions.delete("stalled");
		await tickAfter(watchdog, 1);
		sessions.set("stalled", session);
		await tickAfter(watchdog, 1);
		await tickAfter(watchdog, 5);

		expect(logLinesContaining(warnSpy, "— disconnecting")).toHaveLength(2);
	});

	it("ends a session still stalled five minutes after its stall reconnect through invalidate and sends no callback of its own", async () => {
		addSession("stalled", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 5);
		await tickAfter(watchdog, 1);
		await tickAfter(watchdog, 4);
		expect(invalidate).not.toHaveBeenCalled();

		await tickAfter(watchdog, 1);

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("stalled", "receiving_updates_stalled", expect.objectContaining({ trigger: "stalled" }));
		expect(notify).not.toHaveBeenCalled();
	});

	it("ends a stalled session with the stalled reason and trigger and no failing time", async () => {
		addSession("stalled", 500, 100);

		await stallPastItsReconnect(watchdog);

		const [, reason, endDetails] = invalidate.mock.calls[0];
		expect(reason).toBe("receiving_updates_stalled");
		expect(endDetails).toMatchObject({ trigger: "stalled" });
		expect((endDetails as { failingSince?: string }).failingSince).toBeUndefined();
	});

	it("ends a stalled session without waiting for Chat-X to accept a callback", async () => {
		addSession("stalled", 500, 100);
		notify.mockResolvedValue(false);

		await stallPastItsReconnect(watchdog);

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("stalled", "receiving_updates_stalled", expect.objectContaining({ trigger: "stalled" }));
		expect(notify).not.toHaveBeenCalled();
	});

	describe("a stalled session whose reconnect pools a fresh client", () => {
		const unpooledSessionIds = new Set<string>();

		beforeEach(() => {
			unpooledSessionIds.clear();
			vi.mocked(TelegramClientService.getPooledSessionIds).mockImplementation(() =>
				[...sessions.keys()].filter((sessionId) => !unpooledSessionIds.has(sessionId)),
			);
			vi.mocked(TelegramClientService.getFromPool).mockImplementation((sessionId: string) =>
				unpooledSessionIds.has(sessionId) ? undefined : (sessions.get(sessionId)?.client as never),
			);
			vi.mocked(TelegramClientService.removeFromPool).mockImplementation((sessionId) => {
				unpooledSessionIds.add(sessionId);
				return true;
			});
			vi.mocked(TelegramClientService.addToPool).mockImplementation((sessionId) => {
				unpooledSessionIds.delete(sessionId);
			});
		});

		afterEach(() => {
			vi.mocked(TelegramClientService.addToPool).mockReset();
			vi.mocked(TelegramClientService.removeFromPool).mockReset();
		});

		it("pools the session again on the first confirmed stall without ending it or telling Chat-X", async () => {
			const session = addSession("stalled", 500, 100);

			await tickAfter(watchdog, 0);
			await tickAfter(watchdog, 5);
			await flushReconnects();

			expect(session.connect).toHaveBeenCalled();
			expect(TelegramClientService.addToPool).toHaveBeenCalledWith("stalled", session.client, "user-stalled");
			expect(TelegramClientService.getPooledSessionIds()).toContain("stalled");
			expect(invalidate).not.toHaveBeenCalled();
			expect(notify).not.toHaveBeenCalled();
			expect(logLinesContaining(warnSpy, "user=user-stalled stopped receiving updates")).toEqual([
				[expect.stringContaining("because of a stall")],
			]);
		});

		it("keeps a session that receives an update after the reconnect and reconnects it again on a later stall", async () => {
			const session = addSession("recovered", 500, 100);

			await tickAfter(watchdog, 0);
			await tickAfter(watchdog, 5);
			session.localPosition = 500;
			await tickAfter(watchdog, 1);
			session.localPosition = 501;
			session.serverPosition = 501;
			await tickAfter(watchdog, 1);
			session.serverPosition = 900;
			await tickAfter(watchdog, 1);
			await tickAfter(watchdog, 5);
			await flushReconnects();

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(2);
			expect(TelegramClientService.getPooledSessionIds()).toContain("recovered");
			expect(invalidate).not.toHaveBeenCalled();
			expect(notify).not.toHaveBeenCalled();
		});

		it("ends a session whose fresh client starts level with the server but then stalls without receiving an update", async () => {
			const session = addSession("synced", 500, 100);

			await tickAfter(watchdog, 0);
			await tickAfter(watchdog, 5);
			session.localPosition = 500;
			await tickAfter(watchdog, 1);
			session.serverPosition = 900;
			await tickAfter(watchdog, 1);
			await tickAfter(watchdog, 5);

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith("synced", "receiving_updates_stalled", expect.objectContaining({ trigger: "stalled" }));
		});

		it("ends a session that is still behind five minutes after the reconnect", async () => {
			addSession("stuck", 500, 100);

			await stallPastItsReconnect(watchdog);

			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith("stuck", "receiving_updates_stalled", expect.objectContaining({ trigger: "stalled" }));
		});
	});

	it("does nothing but log when most sessions are behind", async () => {
		addSession("stalled-one", 500, 100);
		addSession("stalled-two", 500, 100);
		addSession("healthy", 100, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 5);
		await tickAfter(watchdog, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
		expect(
			logLinesContaining(warnSpy, "2/3 sessions stopped receiving updates"),
		).toHaveLength(1);
	});

	it("limits repeating log lines", async () => {
		addSession("stalled", 500, 100);
		notify.mockResolvedValue(false);

		await tickAfter(watchdog, 0);
		for (let minute = 0; minute < 6; minute++) await tickAfter(watchdog, 1);

		expect(logLinesContaining(warnSpy, "stopped receiving updates")).toHaveLength(1);
	});

	it("logs when a tick overruns", async () => {
		const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
		vi.spyOn(
			watchdog as unknown as { evictLoggedOutSessions: () => Promise<void> },
			"evictLoggedOutSessions",
		).mockReturnValue(new Promise(() => {}));

		void runTick(watchdog);
		await vi.advanceTimersByTimeAsync(6 * MINUTE_MS);
		await runTick(watchdog);
		await vi.advanceTimersByTimeAsync(MINUTE_MS);
		await runTick(watchdog);

		expect(
			logLinesContaining(errorSpy, "[Watchdog] Tick still running after 360s"),
		).toHaveLength(1);
	});
});

describe("TelegramSessionWatchdog existing behaviour", () => {
	let watchdog: TelegramSessionWatchdog;

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	async function runTickThroughCredentialRetries(): Promise<void> {
		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(20_000);
		await tick;
	}

	function failWithDeadCredentials(session: FakeSession): void {
		session.probeError = Object.assign(new Error("AUTH_KEY_UNREGISTERED"), {
			code: 401,
		});
	}

	function authorizationCheckFailedCallbacks() {
		return notify.mock.calls.filter(([, , , , , reason]) => reason === "authorization_check_failed");
	}

	function spyOnProbes() {
		return vi.spyOn(
			watchdog as unknown as { probeSession: () => Promise<unknown> },
			"probeSession",
		);
	}

	it("ends a session with dead credentials once after one confirmation and sends no callback of its own", async () => {
		failWithDeadCredentials(addSession("dead", 100, 100));
		const probeSession = spyOnProbes();

		await runTickThroughCredentialRetries();

		expect(probeSession).toHaveBeenCalledTimes(3);
		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("dead", "authorization_check_failed", expect.objectContaining({ trigger: "probe" }));
		expect(authorizationCheckFailedCallbacks()).toHaveLength(0);
	});

	it("keeps a session whose credential error clears on a confirmation retry and ends nothing", async () => {
		const session = addSession("dead", 100, 100);
		failWithDeadCredentials(session);

		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(4_000);
		session.probeError = undefined;
		await vi.advanceTimersByTimeAsync(16_000);
		await tick;

		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});

	it("ends a session with dead credentials through invalidate and sends no callback of its own", async () => {
		failWithDeadCredentials(addSession("dead", 100, 100));

		await runTickThroughCredentialRetries();

		expect(invalidate).toHaveBeenCalledWith("dead", "authorization_check_failed", expect.objectContaining({ trigger: "probe" }));
		expect(notify).not.toHaveBeenCalled();
	});

	describe("a session missing from the pool", () => {
		beforeEach(() => {
			vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
			vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
			addSession("missing", 100, 100).connect.mockRejectedValue(
				Object.assign(new Error("AUTH_KEY_UNREGISTERED"), { code: 401 }),
			);
		});

		it("ends it through invalidate and sends no disconnect callback of its own when its credentials are dead", async () => {
			await runTickThroughCredentialRetries();

			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith("missing", "authorization_check_failed", expect.objectContaining({ trigger: "reconnect" }));
			expect(authorizationCheckFailedCallbacks()).toHaveLength(0);
		});

		it("gives the Telegram code of the reconnect error as the reason", async () => {
			sessions.get("missing")!.connect.mockRejectedValue(
				Object.assign(new Error("RPCError 406: AUTH_KEY_DUPLICATED"), {
					errorMessage: "AUTH_KEY_DUPLICATED",
					code: 406,
				}),
			);

			await runTickThroughCredentialRetries();

			expect(invalidate).toHaveBeenCalledWith("missing", "AUTH_KEY_DUPLICATED", expect.objectContaining({ trigger: "reconnect" }));
		});

		it("ends it with the reconnect trigger and the Telegram error that ended the retries", async () => {
			await runTickThroughCredentialRetries();

			expect(sessions.get("missing")!.connect).toHaveBeenCalledTimes(3);
			expect(invalidate).toHaveBeenCalledTimes(1);
			const [, , endDetails] = invalidate.mock.calls[0];
			expect(endDetails).toMatchObject({ trigger: "reconnect" });
			expect((endDetails as { error: Error }).error.message).toBe("AUTH_KEY_UNREGISTERED");
		});
	});

	describe("a session missing from the pool that fails to reconnect for a reason other than its credentials", () => {
		beforeEach(() => {
			vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
			vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
			addSession("missing", 100, 100).connect.mockRejectedValue(new Error("network down"));
		});

		function lifecycleReasons(): string[] {
			return notify.mock.calls.map(([, , , , , reason]) => String(reason));
		}

		it("tells Chat-X it is reconnecting and then that the reconnect failed, and keeps the session", async () => {
			await runTick(watchdog);
			await flushReconnects();

			expect(lifecycleReasons()).toEqual(["reconnecting", "reconnect_failed"]);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("does not repeat the callbacks on the next tick, as the next attempt is due two minutes after the first one started", async () => {
			await runTick(watchdog);
			await flushReconnects();
			await runTick(watchdog);
			await flushReconnects();

			expect(lifecycleReasons()).toEqual(["reconnecting", "reconnect_failed"]);
			expect(sessions.get("missing")!.connect).toHaveBeenCalledTimes(1);
			expect(invalidate).not.toHaveBeenCalled();
		});
	});

	describe("a session row that is disconnecting", () => {
		beforeEach(() => {
			vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
			vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
			addSession("ended", 100, 100);
			sessionRows[0].status = "disconnecting";
			sessionRows[0].disconnect_reason = "SESSION_REVOKED";
		});

		it("has its end notice sent again on the next tick without reconnecting it", async () => {
			await runTick(watchdog);

			expect(TelegramClientService.notifySessionEnded).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.notifySessionEnded).toHaveBeenCalledWith(
				"ended",
				"https://example.com/ended",
				"user-ended",
				"SESSION_REVOKED",
			);
			expect(TelegramClientService.create).not.toHaveBeenCalled();
			expect(notify).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is not sent again once the row is disconnected", async () => {
			await runTick(watchdog);
			sessionRows[0].status = "disconnected";
			await runTick(watchdog);

			expect(TelegramClientService.notifySessionEnded).toHaveBeenCalledTimes(1);
		});
	});

	it("does not send an end notice for an old active session row without a reason that is missing from the pool", async () => {
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
		addSession("missing", 100, 100);
		sessionRows[0].disconnect_reason = null;

		await runTick(watchdog);
		await flushReconnects();

		expect(TelegramClientService.notifySessionEnded).not.toHaveBeenCalled();
		expect(TelegramClientService.create).toHaveBeenCalledWith("missing");
	});

	it("reads active and disconnecting rows of this server in the one tick query", async () => {
		addSession("healthy", 100, 100);

		await runTick(watchdog);

		const tickQueries = recordedConditions
			.map((condition) => new PgDialect().sqlToQuery(condition))
			.filter((query) => query.sql.includes('"server_name"') && !query.sql.includes('"session_id"'));
		expect(tickQueries).toHaveLength(1);
		expect(tickQueries[0].sql).toContain('"status" in (');
		expect(tickQueries[0].params).toEqual(
			expect.arrayContaining(["active", "disconnecting", "test-server"]),
		);
	});

	it("looks a stalled session up only among active rows", async () => {
		addSession("stalled", 500, 100);

		await tickAfter(watchdog, 0);
		await tickAfter(watchdog, 5);

		const sessionLookups = recordedConditions
			.map((condition) => new PgDialect().sqlToQuery(condition))
			.filter((query) => query.sql.includes('"session_id" ='));
		expect(sessionLookups.length).toBeGreaterThan(0);
		for (const lookup of sessionLookups) {
			expect(lookup.sql).toContain('"status" =');
			expect(lookup.params).toContain("active");
		}
	});

	it("skips eviction when most sessions fail the probe", async () => {
		for (const sessionId of ["one", "two", "three"]) {
			addSession(sessionId, 100, 100).probeError = new Error("network down");
		}

		for (let check = 0; check < 12; check++) await tickAfter(watchdog, 1);

		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});

	it("reconnects an active session that is missing from the pool", async () => {
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
		const reconnected = addSession("missing", 100, 100);

		await tickAfter(watchdog, 0);
		await flushReconnects();

		expect(TelegramClientService.create).toHaveBeenCalledWith("missing");
		expect(reconnected.connect).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.addToPool).toHaveBeenCalledWith(
			"missing",
			reconnected.client,
			"user-missing",
		);
	});
});

describe("TelegramSessionWatchdog failed authorization checks", () => {
	let watchdog: TelegramSessionWatchdog;
	let warnSpy: ReturnType<typeof vi.spyOn>;

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	async function failChecksEvery(intervalSeconds: number, times: number): Promise<void> {
		for (let check = 0; check < times; check++) {
			await vi.advanceTimersByTimeAsync(intervalSeconds * 1000);
			await runTick(watchdog);
		}
	}

	function addFlakySession(sessionId: string): FakeSession {
		const session = addSession(sessionId, 100, 100);
		session.probeError = new Error("authorization probe timed out");
		return session;
	}

	it("sends no callback on a single failed check", async () => {
		addFlakySession("flaky");

		await failChecksEvery(60, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("sends no callback when the checks failed for less than three minutes", async () => {
		addFlakySession("flaky");

		await failChecksEvery(10, 18);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("hands the session over to reconnect, without ending it, when the checks failed for three minutes, sending no callback of its own", async () => {
		addFlakySession("flaky");

		await failChecksEvery(10, 19);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("flaky");
		expect(notify).not.toHaveBeenCalled();
	});

	it("waits for three minutes after the first failed check when checks come every minute", async () => {
		addFlakySession("flaky");

		await failChecksEvery(60, 3);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expectHandedOverToReconnect("flaky");
	});

	it("needs at least three failed checks even when three minutes have passed", async () => {
		addFlakySession("flaky");

		await failChecksEvery(0, 1);
		await failChecksEvery(300, 1);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expectHandedOverToReconnect("flaky");
	});

	it("restarts the three minutes after a successful check", async () => {
		const session = addFlakySession("flaky");

		await failChecksEvery(60, 3);
		session.probeError = undefined;
		await failChecksEvery(60, 1);
		session.probeError = new Error("authorization probe timed out");
		await failChecksEvery(60, 3);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expectHandedOverToReconnect("flaky");
	});

	it("keeps the time failed before a tick where most sessions fail and does not count the outage", async () => {
		const flaky = addFlakySession("flaky");
		const others = [addSession("other-one", 100, 100), addSession("other-two", 100, 100)];

		await failChecksEvery(60, 3);
		for (const other of others) other.probeError = new Error("network down");
		await failChecksEvery(60, 5);
		for (const other of others) other.probeError = undefined;
		await failChecksEvery(60, 1);

		expect(flaky.probeError).toBeDefined();
		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("flaky");
	});

	function setProbeFailing(session: FakeSession, failing: boolean): void {
		session.probeError = failing ? new Error("authorization probe timed out") : undefined;
	}

	it("still hands a session failing alone over to reconnect when the only healthy session times out now and then", async () => {
		addFlakySession("dead");
		const healthy = addSession("healthy", 100, 100);

		for (let check = 1; check <= 12; check++) {
			setProbeFailing(healthy, check % 3 === 0);
			await failChecksEvery(60, 1);
		}

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("dead");
	});

	it("still hands a session failing alone over to reconnect when two of three sessions fail now and then", async () => {
		addFlakySession("dead");
		const healthySessions = [addSession("healthy-one", 100, 100), addSession("healthy-two", 100, 100)];

		for (let check = 1; check <= 12; check++) {
			for (const healthy of healthySessions) setProbeFailing(healthy, check % 3 === 0);
			await failChecksEvery(60, 1);
		}

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("dead");
	});

	it("does not count a five minute outage and hands the session over to reconnect after three minutes of failing alone", async () => {
		addFlakySession("dead");
		const healthy = addSession("healthy", 100, 100);

		setProbeFailing(healthy, true);
		await failChecksEvery(60, 5);
		setProbeFailing(healthy, false);
		await failChecksEvery(60, 3);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("dead");
	});

	it("adds the time failed alone before and after an outage", async () => {
		addFlakySession("dead");
		const healthy = addSession("healthy", 100, 100);

		await failChecksEvery(10, 16);
		setProbeFailing(healthy, true);
		await failChecksEvery(10, 30);
		setProbeFailing(healthy, false);
		await failChecksEvery(10, 3);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(10, 1);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("dead");
	});

	it("forgets earlier failures of a session that passes on a tick where most sessions fail", async () => {
		const flaky = addFlakySession("flaky");
		const others = [addSession("other-one", 100, 100), addSession("other-two", 100, 100)];

		await failChecksEvery(60, 3);
		setProbeFailing(flaky, false);
		for (const other of others) setProbeFailing(other, true);
		await failChecksEvery(60, 1);
		setProbeFailing(flaky, true);
		for (const other of others) setProbeFailing(other, false);
		await failChecksEvery(60, 3);

		expect(notify).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();

		await failChecksEvery(60, 1);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("flaky");
	});

	it("logs that all sessions failed at most once per ten minutes during a long outage", async () => {
		addFlakySession("one");
		addFlakySession("two");

		await failChecksEvery(10, 60);

		expect(logLinesContaining(warnSpy, "sessions failed authorization")).toHaveLength(1);

		await failChecksEvery(10, 2);

		expect(logLinesContaining(warnSpy, "sessions failed authorization")).toHaveLength(2);
	});

	it("logs that most sessions failed at most once per ten minutes during a long outage", async () => {
		addFlakySession("one");
		addFlakySession("two");
		addSession("three", 100, 100);

		await failChecksEvery(10, 60);

		expect(logLinesContaining(warnSpy, "sessions failed — likely")).toHaveLength(1);

		await failChecksEvery(10, 2);

		expect(logLinesContaining(warnSpy, "sessions failed — likely")).toHaveLength(2);
	});

	it("hands a session without a session row over to reconnect after three minutes of failed checks", async () => {
		addFlakySession("orphan");
		sessionRows.length = 0;
		const logSpy = vi.spyOn(console, "log");

		await failChecksEvery(60, 4);

		expect(notify).not.toHaveBeenCalled();
		expectHandedOverToReconnect("orphan");
		expect(logLinesContaining(logSpy, "consecutive times — revoked")).toHaveLength(0);
	});

	describe("the last probe error of a session whose checks keep failing", () => {
		function telegramError(errorMessage: string, code: number): Error {
			return Object.assign(new Error(`RPCError ${code}: ${errorMessage}`), { errorMessage, code });
		}

		async function failChecksForThreeMinutes(): Promise<void> {
			await failChecksEvery(10, 19);
		}

		it("hands the session over to reconnect when the last probe error carries a Telegram code", async () => {
			const session = addFlakySession("flaky");
			session.probeError = telegramError("RPC_CALL_FAIL", 500);

			await failChecksForThreeMinutes();

			expectHandedOverToReconnect("flaky");
		});

		it("uses the Telegram code of a confirmed credential error", async () => {
			const session = addSession("revoked", 100, 100);
			session.probeError = telegramError("SESSION_REVOKED", 401);

			const tick = runTick(watchdog);
			await vi.advanceTimersByTimeAsync(20_000);
			await tick;

			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith("revoked", "SESSION_REVOKED", expect.objectContaining({ trigger: "probe" }));
		});
	});

	it("logs the failed checks at most once per ten minutes", async () => {
		addFlakySession("flaky");
		await failChecksEvery(10, 18);

		const lines = logLinesContaining(warnSpy, "authorization check failed");
		expect(lines).toHaveLength(1);
		expect(lines[0][0]).toBe(
			"[Watchdog] Session authorization check failed (failed checks: 1, failing for 0s)",
		);
	});
});

describe("TelegramSessionWatchdog tick errors", () => {
	let watchdog: TelegramSessionWatchdog;
	const sessionString = "secret-session-string-4c8e";

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		watchdog.stop();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("never carries the session string when a tick fails because ending a stalled session fails in the database", async () => {
		addSession(sessionString, 500, 100);
		sessionRows[0].telegram_user_id = "777";
		invalidate.mockRejectedValue(databaseFailure(sessionString));
		watchdog.start();

		await vi.advanceTimersByTimeAsync(13 * 60_000);

		expect(invalidate).toHaveBeenCalled();
		expect(everythingLogged()).not.toContain(sessionString);
		expect(everythingLogged()).toContain("connect ECONNREFUSED");
	});

	it("never carries the session string when the lookup for the catch-up log line fails in the database", async () => {
		addSession(sessionString, 500, 100);
		sessionRows[0].telegram_user_id = "777";
		lookupFailure = databaseFailure(sessionString);
		pendingLookupFailures = 1;

		await tickAfter(watchdog, 0);

		expect(everythingLogged()).not.toContain(sessionString);
		expect(everythingLogged()).toContain("connect ECONNREFUSED");
	});
});

describe("TelegramSessionWatchdog revoke log", () => {
	let watchdog: TelegramSessionWatchdog;

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("writes no revoked line when the end flow found no active session to end", async () => {
		const logSpy = vi.spyOn(console, "log");
		invalidate.mockResolvedValue(false);
		addSession("revoked", 100, 100).probeError = Object.assign(new Error("AUTH_KEY_UNREGISTERED"), {
			code: 401,
		});

		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(20_000);
		await tick;

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(logLinesContaining(logSpy, "revoked")).toHaveLength(0);
	});
});

describe("TelegramSessionWatchdog reported session problems", () => {
	let watchdog: TelegramSessionWatchdog;

	type ProblemListener = (
		sessionId: string,
		kind: "logged_out" | "frozen",
		error: unknown,
		requestName: string,
	) => unknown;

	function reportProblem(sessionId: string, kind: "logged_out" | "frozen", error: unknown): void {
		const listener = (TelegramClientService as unknown as { sessionProblemListener?: ProblemListener })
			.sessionProblemListener;
		void listener!(sessionId, kind, error, "messages.SendMessage");
	}

	function telegramError(errorMessage: string, code: number): Error {
		return Object.assign(new Error(`RPCError ${code}: ${errorMessage}`), { errorMessage, code });
	}

	function spyOnProbes() {
		return vi.spyOn(
			watchdog as unknown as { probeSession: () => Promise<unknown> },
			"probeSession",
		);
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		watchdog.start();
	});

	afterEach(() => {
		watchdog.stop();
		(TelegramClientService as unknown as { sessionProblemListener?: unknown }).sessionProblemListener = undefined;
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("registers itself as the listener of session problems when it starts", () => {
		expect(
			(TelegramClientService as unknown as { sessionProblemListener?: unknown }).sessionProblemListener,
		).toEqual(expect.any(Function));
	});

	it("registers itself as the checker of sessions that are reconnecting when it starts, and removes it when it stops", async () => {
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
		notify.mockImplementation(() => new Promise<boolean>(() => {}));
		addSession("reconnecting", 100, 100);

		void runTick(watchdog);
		await flushReconnects();

		expect(TelegramClientService.isReconnecting("reconnecting")).toBe(true);
		expect(TelegramClientService.isReconnecting("unknown")).toBe(false);

		watchdog.stop();

		expect(TelegramClientService.isReconnecting("reconnecting")).toBe(false);
	});

	it("ends a logged out session as soon as the reprobe confirms it, without waiting for a tick", async () => {
		const reportedError = telegramError("SESSION_REVOKED", 401);
		addSession("reported", 100, 100).probeError = reportedError;
		const probeSession = spyOnProbes();

		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(20_000);

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("reported", "SESSION_REVOKED", {
			trigger: "invoke:messages.SendMessage",
			error: reportedError,
		});
		expect(notify).not.toHaveBeenCalled();
	});

	it("keeps the session and tells nobody when the reprobe finds it authorized", async () => {
		const reportedError = telegramError("SESSION_REVOKED", 401);
		const session = addSession("reported", 100, 100);
		session.probeError = reportedError;

		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(4_000);
		session.probeError = undefined;
		await vi.advanceTimersByTimeAsync(20_000);

		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});

	it("ends a frozen account directly with its Telegram code and does not reprobe", async () => {
		const reportedError = telegramError("FROZEN_METHOD_INVALID", 420);
		addSession("reported", 100, 100);
		const probeSession = spyOnProbes();

		reportProblem("reported", "frozen", reportedError);
		await vi.advanceTimersByTimeAsync(0);

		expect(probeSession).not.toHaveBeenCalled();
		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("reported", "FROZEN_METHOD_INVALID", {
			trigger: "invoke:messages.SendMessage",
			error: reportedError,
		});
	});

	it("confirms and ends a session once when a tick and a report find it logged out together", async () => {
		const reportedError = telegramError("SESSION_REVOKED", 401);
		addSession("reported", 100, 100).probeError = reportedError;
		const probeSession = spyOnProbes();

		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(1_000);
		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(20_000);
		await tick;

		expect(probeSession).toHaveBeenCalledTimes(3);
		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("confirms and ends a session once when two reports arrive together", async () => {
		const reportedError = telegramError("SESSION_REVOKED", 401);
		addSession("reported", 100, 100).probeError = reportedError;
		const probeSession = spyOnProbes();

		reportProblem("reported", "logged_out", reportedError);
		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(20_000);

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("ends a frozen account once when two reports arrive together", async () => {
		addSession("reported", 100, 100);

		reportProblem("reported", "frozen", telegramError("FROZEN_METHOD_INVALID", 420));
		reportProblem("reported", "frozen", telegramError("FROZEN_METHOD_INVALID", 420));
		await vi.advanceTimersByTimeAsync(0);

		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("confirms a session again on a later report after the first confirmation found it authorized", async () => {
		const reportedError = telegramError("SESSION_REVOKED", 401);
		const session = addSession("reported", 100, 100);
		session.probeError = reportedError;

		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(4_000);
		session.probeError = undefined;
		await vi.advanceTimersByTimeAsync(20_000);
		session.probeError = reportedError;
		reportProblem("reported", "logged_out", reportedError);
		await vi.advanceTimersByTimeAsync(20_000);

		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("ignores a report for a session that is no longer in the pool", async () => {
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
		const probeSession = spyOnProbes();

		reportProblem("gone", "logged_out", telegramError("SESSION_REVOKED", 401));
		reportProblem("gone", "frozen", telegramError("FROZEN_METHOD_INVALID", 420));
		await vi.advanceTimersByTimeAsync(20_000);

		expect(probeSession).not.toHaveBeenCalled();
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("does not throw when ending the session fails", async () => {
		addSession("reported", 100, 100);
		invalidate.mockRejectedValue(new Error("database unavailable"));

		reportProblem("reported", "frozen", telegramError("FROZEN_METHOD_INVALID", 420));

		await expect(vi.advanceTimersByTimeAsync(0)).resolves.not.toThrow();
	});
});

describe("TelegramSessionWatchdog reported problem errors", () => {
	let watchdog: TelegramSessionWatchdog;
	const sessionString = "secret-session-string-4c8e";

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		watchdog.start();
	});

	afterEach(() => {
		watchdog.stop();
		(TelegramClientService as unknown as { sessionProblemListener?: unknown }).sessionProblemListener = undefined;
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("never carries the session string when ending a reported session fails in the database", async () => {
		addSession(sessionString, 100, 100);
		invalidate.mockRejectedValue(databaseFailure(sessionString));
		const listener = (TelegramClientService as unknown as {
			sessionProblemListener: (sessionId: string, kind: string, error: unknown, requestName: string) => void;
		}).sessionProblemListener;

		listener(sessionString, "frozen", new Error("FROZEN_METHOD_INVALID"), "messages.SendMessage");
		await vi.advanceTimersByTimeAsync(0);

		expect(everythingLogged()).not.toContain(sessionString);
		expect(everythingLogged()).toContain("connect ECONNREFUSED");
	});
});

describe("TelegramSessionWatchdog with the real event handler wrapper", () => {
	let watchdog: TelegramSessionWatchdog;
	let handler: EventHandler;

	function revoked(): Error {
		return Object.assign(new Error("RPCError 401: SESSION_REVOKED"), {
			errorMessage: "SESSION_REVOKED",
			code: 401,
		});
	}

	function wireSession(reply: () => Promise<unknown> = () => Promise.reject(revoked())): {
		invoke: ReturnType<typeof vi.fn>;
	} {
		const telegramClient = {
			connected: true,
			invoke: vi.fn(reply),
			updateManager: { state: { pts: 100 } },
			catchUp: vi.fn(),
		};
		addSession("wired", 100, 100);
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue(["wired"]);
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue({
			getClient: () => telegramClient,
			isConnected: () => true,
			isConnectionDead: () => false,
			destroy: vi.fn(async () => {}),
		} as never);
		handler = new EventHandler(telegramClient as never, "42", "wired", (kind, error, requestName) =>
			(TelegramClientService as unknown as {
				sessionProblemListener?: (sessionId: string, kind: string, error: unknown, requestName: string) => void;
			}).sessionProblemListener?.("wired", kind, error, requestName),
		);
		(handler as unknown as { limitCatchUpDuration: () => void }).limitCatchUpDuration();
		return telegramClient;
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		watchdog.start();
	});

	afterEach(() => {
		handler?.stop();
		watchdog.stop();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("ends a logout found by the probe with the probe trigger, not the trigger of the probe's own call", async () => {
		wireSession();

		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(20_000);
		await tick;

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith(
			"wired",
			"SESSION_REVOKED",
			expect.objectContaining({ trigger: "probe" }),
		);
	});

	it("still ends a logout found by a send with the trigger of that request", async () => {
		const telegramClient = wireSession();

		void telegramClient
			.invoke(new Api.messages.SendMessage({ peer: new Api.InputPeerSelf(), message: "hello" }))
			.catch(() => {});
		await vi.advanceTimersByTimeAsync(20_000);

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith(
			"wired",
			"SESSION_REVOKED",
			expect.objectContaining({ trigger: "invoke:messages.SendMessage" }),
		);
	});

	it("hands a connected session over to the reconnect after two catch-up replies in a row are lost", async () => {
		const telegramClient = wireSession(() => new Promise(() => {}));
		const getDifference = () =>
			new Api.updates.GetDifference({ pts: 100, date: 1, qts: 0 });

		void telegramClient.invoke(getDifference()).catch(() => {});
		await vi.advanceTimersByTimeAsync(121_000);

		expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

		void telegramClient.invoke(getDifference()).catch(() => {});
		await vi.advanceTimersByTimeAsync(121_000);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		const pooledClient = TelegramClientService.getFromPool("wired")!;
		expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("wired", pooledClient);
		expect(pooledClient.destroy).toHaveBeenCalledTimes(1);
		expect(invalidate).not.toHaveBeenCalled();
	});
});

describe("TelegramSessionWatchdog rate limited probes", () => {
	let watchdog: TelegramSessionWatchdog;

	function floodWait(seconds: number): Error {
		return new errors.FloodWaitError({ request: new Api.updates.GetState(), capture: seconds });
	}

	function spyOnProbes() {
		return vi.spyOn(
			watchdog as unknown as { probeSession: () => Promise<unknown> },
			"probeSession",
		);
	}

	async function runTickAfterSeconds(seconds: number): Promise<void> {
		await vi.advanceTimersByTimeAsync(seconds * 1000);
		await runTick(watchdog);
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
	});

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("does not probe a session during the seconds Telegram asked it to wait, then probes it again", async () => {
		const session = addSession("limited", 100, 100);
		session.probeError = floodWait(200);
		const probeSession = spyOnProbes();

		await runTick(watchdog);
		session.probeError = undefined;
		for (let minute = 0; minute < 3; minute++) await runTickAfterSeconds(60);
		await runTickAfterSeconds(19);

		expect(probeSession).toHaveBeenCalledTimes(1);
		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();

		await runTickAfterSeconds(2);

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});

	it("ends nobody for a session that keeps answering with a rate limit", async () => {
		addSession("limited", 100, 100).probeError = floodWait(30);

		for (let check = 0; check < 40; check++) await runTickAfterSeconds(10);

		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});

	it("adds neither failing time nor checks to a failure run while the session is rate limited", async () => {
		const session = addSession("flaky", 100, 100);
		session.probeError = new Error("authorization probe timed out");
		for (let check = 0; check < 5; check++) await runTickAfterSeconds(10);
		session.probeError = floodWait(100);
		await runTickAfterSeconds(10);
		session.probeError = new Error("authorization probe timed out");
		for (let check = 0; check < 21; check++) await runTickAfterSeconds(10);

		expect(invalidate).not.toHaveBeenCalled();

		for (let check = 0; check < 3; check++) await runTickAfterSeconds(10);
		for (let check = 0; check < 4; check++) await runTickAfterSeconds(10);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("flaky");
	});

	it("leaves a rate limited session out of both the failed and the total count of the majority rule", async () => {
		addSession("limited", 100, 100).probeError = floodWait(100_000);
		addSession("failing", 100, 100).probeError = new Error("authorization probe timed out");
		addSession("healthy", 100, 100);

		for (let check = 0; check < 19; check++) await runTickAfterSeconds(10);

		expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
		expectHandedOverToReconnect("failing");
	});

	it("does not end a session as stalled during a rate limit and counts the five minutes again from the first fresh position after it", async () => {
		const session = addSession("limited", 500, 100);
		session.probeError = floodWait(400);

		await runTick(watchdog);
		session.probeError = undefined;
		for (let minute = 0; minute < 6; minute++) await runTickAfterSeconds(60);

		expect(invalidate).not.toHaveBeenCalled();

		await runTickAfterSeconds(60);
		for (let minute = 0; minute < 4; minute++) await runTickAfterSeconds(60);

		expect(invalidate).not.toHaveBeenCalled();

		await runTickAfterSeconds(60);

		expectHandedOverToReconnect("limited");
	});

	it("does not take a rate limit answered during the credential reprobe for a credential error", async () => {
		const session = addSession("revoked", 100, 100);
		session.probeError = Object.assign(new Error("RPCError 401: SESSION_REVOKED"), {
			errorMessage: "SESSION_REVOKED",
			code: 401,
		});
		const probeSession = spyOnProbes();

		const tick = runTick(watchdog);
		await vi.advanceTimersByTimeAsync(4_000);
		session.probeError = floodWait(60);
		await vi.advanceTimersByTimeAsync(2_000);
		session.probeError = Object.assign(new Error("RPCError 401: SESSION_REVOKED"), {
			errorMessage: "SESSION_REVOKED",
			code: 401,
		});
		await vi.advanceTimersByTimeAsync(20_000);
		await tick;

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(invalidate).not.toHaveBeenCalled();
		expect(notify).not.toHaveBeenCalled();
	});
});

describe("TelegramSessionWatchdog reconnects of sessions missing from the pool", () => {
	let watchdog: TelegramSessionWatchdog;
	let pendingConnects: { sessionId: string; resolve: () => void; reject: (error: unknown) => void }[];

	function addMissingSessions(count: number): string[] {
		const sessionIds = Array.from({ length: count }, (_, index) => `missing-${index}`);
		for (const sessionId of sessionIds) addSession(sessionId, 100, 100);
		return sessionIds;
	}

	async function startTick(): Promise<void> {
		void runTick(watchdog);
		await flushReconnects();
	}

	function connectedSessionIds(): string[] {
		return vi.mocked(TelegramClientService.create).mock.calls.map(([sessionId]) => sessionId);
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		pendingConnects = [];
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue([]);
		vi.mocked(TelegramClientService.getFromPool).mockReturnValue(undefined);
		vi.mocked(TelegramClientService.create).mockImplementation((sessionId: string) => {
			const session = sessions.get(sessionId)!;
			session.connect.mockImplementation(
				() =>
					new Promise<void>((resolve, reject) => {
						pendingConnects.push({
							sessionId,
							resolve: () => {
								session.connected = true;
								resolve();
							},
							reject,
						});
					}),
			);
			return session.client as never;
		});
	});

	afterEach(() => {
		watchdog.stop();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("connects at most ten sessions at once and starts the next one when one finishes", async () => {
		addMissingSessions(15);

		await startTick();

		expect(TelegramClientService.create).toHaveBeenCalledTimes(10);

		pendingConnects[0].resolve();
		await flushReconnects();

		expect(TelegramClientService.create).toHaveBeenCalledTimes(11);
		expect(connectedSessionIds()[10]).toBe("missing-10");
	});

	it("starts the waiting sessions as the connecting ones finish, until all fifteen have been tried once", async () => {
		addMissingSessions(15);

		await startTick();
		for (let finished = 0; finished < 15; finished++) {
			pendingConnects[finished].resolve();
			await flushReconnects();
		}

		expect(new Set(connectedSessionIds()).size).toBe(15);
		expect(TelegramClientService.create).toHaveBeenCalledTimes(15);
	});

	it("lets the tick finish while the reconnects are still pending", async () => {
		addMissingSessions(3);
		const tickFinished = vi.fn();

		void runTick(watchdog).then(tickFinished);
		await flushReconnects();

		expect(TelegramClientService.create).toHaveBeenCalledTimes(3);
		expect(tickFinished).toHaveBeenCalledTimes(1);
	});

	it("probes the pooled sessions on the next tick while a reconnect is still pending", async () => {
		addSession("healthy", 100, 100);
		addSession("stuck", 100, 100);
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue(["healthy"]);
		vi.mocked(TelegramClientService.getFromPool).mockImplementation((sessionId) => (sessionId === "healthy" ? (sessions.get(sessionId)!.client as never) : undefined));
		const probeSession = vi.spyOn(
			watchdog as unknown as { probeSession: () => Promise<unknown> },
			"probeSession",
		);

		await startTick();
		await vi.advanceTimersByTimeAsync(60_000);
		await startTick();

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(connectedSessionIds()).toEqual(["stuck"]);
	});

	it("does not start a session again on the next tick while its reconnect is still pending", async () => {
		addMissingSessions(1);

		await startTick();
		await startTick();

		expect(TelegramClientService.create).toHaveBeenCalledTimes(1);
		expect(notify.mock.calls.filter(([, , , , , reason]) => reason === "reconnecting")).toHaveLength(1);
	});

	it("never connects a waiting session whose row the next tick no longer returns", async () => {
		addMissingSessions(12);

		await startTick();
		const droppedIndex = sessionRows.findIndex((row) => row.session_id === "missing-10");
		sessionRows.splice(droppedIndex, 1);
		await startTick();
		pendingConnects[0].resolve();
		await flushReconnects();
		pendingConnects[1].resolve();
		await flushReconnects();

		expect(connectedSessionIds()).not.toContain("missing-10");
		expect(connectedSessionIds()).toContain("missing-11");
	});

	it("does not start the waiting sessions after the watchdog stopped", async () => {
		addMissingSessions(12);

		await startTick();
		expect(TelegramClientService.create).toHaveBeenCalledTimes(10);

		watchdog.stop();
		pendingConnects[0].resolve();
		pendingConnects[1].resolve();
		await flushReconnects();

		expect(TelegramClientService.create).toHaveBeenCalledTimes(10);
	});

	it("does not retry a failed reconnect before the next tick", async () => {
		addMissingSessions(1);

		await startTick();
		pendingConnects[0].reject(new Error("network down"));
		await vi.advanceTimersByTimeAsync(30_000);

		expect(TelegramClientService.create).toHaveBeenCalledTimes(1);
		expect(
			notify.mock.calls.map(([, , , , , reason]) => String(reason)),
		).toEqual(["reconnecting", "reconnect_failed"]);
	});

	it("sends the reconnecting callback before it connects and nothing more once it is connected", async () => {
		addMissingSessions(1);
		const reconnectedClient = sessions.get("missing-0")!.client;

		await startTick();
		pendingConnects[0].resolve();
		await flushReconnects();

		expect(notify.mock.invocationCallOrder[0]).toBeLessThan(
			vi.mocked(TelegramClientService.create).mock.invocationCallOrder[0],
		);
		expect(notify).toHaveBeenCalledTimes(1);
		expect(TelegramClientService.addToPool).toHaveBeenCalledWith(
			"missing-0",
			reconnectedClient,
			"user-missing-0",
		);
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("closes a client without pooling it when its session ended while it was connecting", async () => {
		addMissingSessions(1);
		await startTick();
		vi.mocked(TelegramClientService.hasEnded).mockReturnValue(true);

		pendingConnects[0].resolve();
		await flushReconnects();

		expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
		expect(sessions.get("missing-0")!.destroy).toHaveBeenCalledTimes(1);
		expect(invalidate).not.toHaveBeenCalled();
		expect(notify.mock.calls.map(([, , , , , reason]) => String(reason))).toEqual(["reconnecting"]);
		const closedLines = vi
			.mocked(console.log)
			.mock.calls.map(([line]) => String(line))
			.filter((line) => line.includes("ended while reconnecting"));
		expect(closedLines).toEqual(["[Watchdog] Session id=1 ended while reconnecting"]);
	});

	it("closes the client of a waiting session that ended before its slot came", async () => {
		addMissingSessions(11);
		await startTick();
		vi.mocked(TelegramClientService.hasEnded).mockImplementation((sessionId) => sessionId === "missing-10");

		pendingConnects[0].resolve();
		await flushReconnects();
		expect(connectedSessionIds()[10]).toBe("missing-10");
		pendingConnects[10].resolve();
		await flushReconnects();

		expect(TelegramClientService.addToPool).not.toHaveBeenCalledWith("missing-10", expect.anything(), expect.anything());
		expect(sessions.get("missing-10")!.destroy).toHaveBeenCalledTimes(1);
	});

	it("logs a failed close of the client of an ended session without the session string", async () => {
		const sessionString = "secret-session-string-4c8e";
		addSession(sessionString, 100, 100);
		sessionRows[0].telegram_user_id = "777";
		vi.mocked(TelegramClientService.hasEnded).mockReturnValue(true);
		sessions.get(sessionString)!.destroy.mockRejectedValue(databaseFailure(sessionString));

		await startTick();
		pendingConnects[0].resolve();
		await flushReconnects();

		expect(everythingLogged()).not.toContain(sessionString);
		expect(everythingLogged()).toContain(
			`Closing the client of session=${TelegramUtils.hashSession(sessionString).slice(0, 12)} failed`,
		);
	});

	it("starts the missing sessions in the same tick while the end notices of disconnecting rows are still being sent, and probes on time on the next tick", async () => {
		addSession("healthy", 100, 100);
		for (let index = 0; index < 20; index++) {
			addSession(`ended-${index}`, 100, 100);
			sessionRows[sessionRows.length - 1].status = "disconnecting";
			sessionRows[sessionRows.length - 1].disconnect_reason = "SESSION_REVOKED";
		}
		addSession("missing", 100, 100);
		vi.mocked(TelegramClientService.getPooledSessionIds).mockReturnValue(["healthy"]);
		vi.mocked(TelegramClientService.getFromPool).mockImplementation((sessionId) => (sessionId === "healthy" ? (sessions.get(sessionId)!.client as never) : undefined));
		vi.mocked(TelegramClientService.notifySessionEnded).mockImplementation(
			() => new Promise((resolve) => setTimeout(() => resolve(true), 4_000)),
		);
		const probeSession = vi.spyOn(
			watchdog as unknown as { probeSession: () => Promise<unknown> },
			"probeSession",
		);

		await startTick();

		expect(connectedSessionIds()).toEqual(["missing"]);

		await vi.advanceTimersByTimeAsync(60_000);
		await startTick();

		expect(probeSession).toHaveBeenCalledTimes(2);
		expect(TelegramClientService.notifySessionEnded).toHaveBeenCalledTimes(40);
	});

	it("writes one warn line with the row id when a reconnect slot is held for more than three minutes, then once per interval", async () => {
		addMissingSessions(1);
		notify.mockImplementation(() => new Promise(() => {}));
		const warnSpy = vi.spyOn(console, "warn");
		const slowLines = () =>
			warnSpy.mock.calls.map(([line]) => String(line)).filter((line) => line.includes("has been reconnecting"));

		await startTick();
		for (let minute = 0; minute < 5; minute++) {
			await vi.advanceTimersByTimeAsync(60_000);
			await startTick();
		}

		expect(slowLines()).toHaveLength(1);
		expect(slowLines()[0]).toContain("id=1");
		expect(slowLines()[0]).not.toContain("missing-0");

		for (let minute = 0; minute < 7; minute++) {
			await vi.advanceTimersByTimeAsync(60_000);
			await startTick();
		}

		expect(slowLines()).toHaveLength(1);

		for (let minute = 0; minute < 3; minute++) {
			await vi.advanceTimersByTimeAsync(60_000);
			await startTick();
		}

		expect(slowLines()).toHaveLength(2);
	});

	describe("errors that carry the session string", () => {
		const sessionString = "secret-session-string-4c8e";

		it("never reaches a log when a reconnect crashes on a database error", async () => {
			addSession(sessionString, 100, 100);
			notify.mockRejectedValue(databaseFailure(sessionString));

			await startTick();

			expect(everythingLogged()).not.toContain(sessionString);
			expect(everythingLogged()).toContain("connect ECONNREFUSED");
		});

		it("never reaches a log when connecting a session fails with a database error", async () => {
			addSession(sessionString, 100, 100);

			await startTick();
			pendingConnects[0].reject(databaseFailure(sessionString));
			await flushReconnects();

			expect(everythingLogged()).not.toContain(sessionString);
			expect(everythingLogged()).toContain("connect ECONNREFUSED");
		});

		it("never reaches a log when sending the end notice of a disconnecting row fails with a database error", async () => {
			addSession(sessionString, 100, 100);
			sessionRows[0].status = "disconnecting";
			sessionRows[0].disconnect_reason = "SESSION_REVOKED";
			vi.mocked(TelegramClientService.notifySessionEnded).mockRejectedValue(databaseFailure(sessionString));

			await startTick();

			expect(everythingLogged()).not.toContain(sessionString);
			expect(everythingLogged()).toContain("connect ECONNREFUSED");
		});

		it("still logs the message of a Telegram error without a cause on the reconnect failure line", async () => {
			addMissingSessions(1);

			await startTick();
			pendingConnects[0].reject(
				Object.assign(new Error("RPCError 500: RPC_CALL_FAIL"), { errorMessage: "RPC_CALL_FAIL" }),
			);
			await flushReconnects();

			expect(everythingLogged()).toContain("Failed to reconnect session id=1: RPCError 500: RPC_CALL_FAIL");
		});
	});
});

describe("TelegramSessionWatchdog sessions that cannot reconnect", () => {
	let watchdog: TelegramSessionWatchdog;
	const pooledSessionIds = new Set<string>();
	const connectBehaviour = new Map<string, () => Promise<void>>();

	function refusedConnection(): Error {
		return Object.assign(new Error("connect ECONNREFUSED 149.154.167.91:443"), { code: "ECONNREFUSED" });
	}

	function addMissingSession(sessionId: string, error: Error = refusedConnection()): void {
		addSession(sessionId, 100, 100);
		connectBehaviour.set(sessionId, () => Promise.reject(error));
	}

	function addPooledSession(sessionId: string): void {
		addSession(sessionId, 100, 100);
		pooledSessionIds.add(sessionId);
	}

	async function tickNow(): Promise<void> {
		void runTick(watchdog);
		await vi.advanceTimersByTimeAsync(0);
	}

	async function tickEveryMinute(times: number): Promise<void> {
		for (let minute = 0; minute < times; minute++) {
			await vi.advanceTimersByTimeAsync(60_000);
			await tickNow();
		}
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.spyOn(console, "error").mockImplementation(() => {});
		pooledSessionIds.clear();
		connectBehaviour.clear();
		vi.mocked(TelegramClientService.getPooledSessionIds).mockImplementation(() => [...pooledSessionIds]);
		vi.mocked(TelegramClientService.getFromPool).mockImplementation(
			(sessionId: string) => (pooledSessionIds.has(sessionId) ? (sessions.get(sessionId)!.client as never) : undefined),
		);
		vi.mocked(TelegramClientService.addToPool).mockImplementation((sessionId) => {
			pooledSessionIds.add(sessionId);
		});
		vi.mocked(TelegramClientService.create).mockImplementation((sessionId: string) => {
			const session = sessions.get(sessionId)!;
			session.connect.mockImplementation(async () => {
				await connectBehaviour.get(sessionId)!();
				session.connected = true;
			});
			return session.client as never;
		});
	});

	afterEach(() => {
		watchdog.stop();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it("keeps a session failing for just under 24 hours and ends it at the first failed attempt at 24 hours, with the system code of the last error", async () => {
		for (const sessionId of ["healthy-1", "healthy-2", "healthy-3", "healthy-4"]) addPooledSession(sessionId);
		const lastError = refusedConnection();
		addMissingSession("missing", lastError);
		const clockStart = Date.now();

		await tickNow();
		await tickEveryMinute(24 * 60 - 1);

		expect(invalidate).not.toHaveBeenCalled();

		await tickEveryMinute(1);

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("missing", "ECONNREFUSED", {
			trigger: "reconnect",
			failingSince: new Date(clockStart).toISOString(),
			error: lastError,
		});
	});

	it.each([
		["Connection to 149.154.167.91:443/TCPFull timed out after 10s", undefined, "connect_timeout"],
		["boom", undefined, "unreachable"],
		["Connection to dc 2 was lost", undefined, "connection_lost"],
	])("gives the reason of the last error when %j ended the session", async (message, code, expectedReason) => {
		addPooledSession("healthy");
		addMissingSession("missing", Object.assign(new Error(message), code ? { code } : {}));

		await tickNow();
		await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);
		await tickNow();

		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(invalidate).toHaveBeenCalledWith("missing", expectedReason, expect.objectContaining({ trigger: "reconnect" }));
	});

	it("starts a new 24 hour clock after a reconnect succeeded", async () => {
		addPooledSession("healthy");
		addMissingSession("missing");

		await tickNow();
		await tickEveryMinute(2);
		connectBehaviour.set("missing", () => Promise.resolve());
		await tickEveryMinute(2);
		expect(pooledSessionIds.has("missing")).toBe(true);

		pooledSessionIds.delete("missing");
		connectBehaviour.set("missing", () => Promise.reject(refusedConnection()));
		await tickEveryMinute(1);
		await vi.advanceTimersByTimeAsync((24 * 60 - 5) * 60_000);
		await tickNow();
		expect(invalidate).not.toHaveBeenCalled();

		await vi.advanceTimersByTimeAsync(5 * 60_000);
		await tickNow();

		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("forgets a session whose row left the query, so a later failure starts a new clock", async () => {
		addPooledSession("healthy");
		addMissingSession("missing");

		await tickNow();
		await tickEveryMinute(2);
		const rowIndex = sessionRows.findIndex((row) => row.session_id === "missing");
		const [removedRow] = sessionRows.splice(rowIndex, 1);
		await tickEveryMinute(5);
		sessionRows.push(removedRow);
		await tickEveryMinute(1);
		await vi.advanceTimersByTimeAsync((24 * 60 - 5) * 60_000);
		await tickNow();

		expect(invalidate).not.toHaveBeenCalled();

		await vi.advanceTimersByTimeAsync(5 * 60_000);
		await tickNow();

		expect(invalidate).toHaveBeenCalledTimes(1);
	});

	it("never ends a session whose reconnect keeps answering with a rate limit and does not try again before the time is over", async () => {
		addPooledSession("healthy");
		addSession("limited", 100, 100);
		connectBehaviour.set("limited", () =>
			Promise.reject(new errors.FloodWaitError({ request: new Api.updates.GetState(), capture: 300 })),
		);
		const create = vi.mocked(TelegramClientService.create);

		await tickNow();

		expect(create).toHaveBeenCalledTimes(1);
		expect(notify.mock.calls.map(([, , , , , reason]) => String(reason))).toEqual([
			"reconnecting",
			"reconnect_failed",
		]);

		await tickEveryMinute(4);

		expect(create).toHaveBeenCalledTimes(1);

		await tickEveryMinute(2);

		expect(create).toHaveBeenCalledTimes(2);

		await tickEveryMinute(4);

		expect(invalidate).not.toHaveBeenCalled();
	});

	it("sends the reconnect failed callback once, for the first failure only, and none for the failure that ends the session", async () => {
		addPooledSession("healthy");
		addMissingSession("missing");

		await tickNow();
		await tickEveryMinute(4);
		await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);
		await tickNow();

		const reasons = notify.mock.calls.map(([, , , , , reason]) => String(reason));
		expect(invalidate).toHaveBeenCalledTimes(1);
		expect(reasons.filter((reason) => reason === "reconnect_failed")).toHaveLength(1);
	});

	it("sends no callback of its own when it ends a session, only the end flow of invalidate", async () => {
		addPooledSession("healthy");
		addMissingSession("missing");

		await tickNow();
		await tickEveryMinute(3);

		expect(invalidate).not.toHaveBeenCalled();

		await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);
		await tickNow();

		expect(invalidate).toHaveBeenCalledTimes(1);
		const reasons = new Set(notify.mock.calls.map(([, , , , , reason]) => String(reason)));
		expect([...reasons].every((reason) => reason === "reconnecting" || reason === "reconnect_failed")).toBe(true);
	});
});

describe("TelegramSessionWatchdog in-place reconnects", () => {
	let watchdog: TelegramSessionWatchdog;
	const pooledSessionIds = new Set<string>();
	let reconnectedNoticeAccepted: boolean;
	let reconnectFailedNoticeAccepted: boolean;

	function refusedConnection(): Error {
		return Object.assign(new Error("connect ECONNREFUSED 149.154.167.91:443"), { code: "ECONNREFUSED" });
	}

	function floodWait(seconds: number): Error {
		return new errors.FloodWaitError({ request: new Api.updates.GetState(), capture: seconds });
	}

	function revokedSession(): Error {
		return Object.assign(new Error("RPCError 401: SESSION_REVOKED"), {
			errorMessage: "SESSION_REVOKED",
			code: 401,
		});
	}

	function addPooledSession(sessionId: string): FakeSession {
		const session = addSession(sessionId, 100, 100);
		pooledSessionIds.add(sessionId);
		return session;
	}

	function addDeadSession(sessionId: string): FakeSession {
		const session = addPooledSession(sessionId);
		session.connectionDead = true;
		return session;
	}

	function addNeitherConnectedNorDeadSession(sessionId: string): FakeSession {
		const session = addPooledSession(sessionId);
		session.connected = false;
		return session;
	}

	function failToConnect(session: FakeSession, error: Error = refusedConnection()): void {
		session.connect.mockImplementation(async () => {
			session.connectionDead = true;
			session.connected = false;
			throw error;
		});
	}

	function connectNeverSettles(session: FakeSession): void {
		session.connect.mockImplementation(() => {
			session.connectionDead = false;
			session.connected = false;
			return new Promise<void>(() => {});
		});
	}

	function addUnpooledSession(sessionId: string, behaviour?: () => Promise<void>): FakeSession {
		const session = addSession(sessionId, 100, 100);
		session.connected = false;
		session.connect.mockImplementation(behaviour ?? (() => Promise.reject(refusedConnection())));
		return session;
	}

	function rowOf(sessionId: string): Record<string, unknown> {
		return sessionRows.find((row) => row.session_id === sessionId)!;
	}

	function markRow(sessionId: string, reason = "ECONNREFUSED"): void {
		rowOf(sessionId).disconnect_reason = reason;
	}

	async function tickNow(): Promise<void> {
		void runTick(watchdog);
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(0);
	}

	async function tickEveryMinute(times: number): Promise<void> {
		for (let minute = 0; minute < times; minute++) {
			await vi.advanceTimersByTimeAsync(MINUTE_MS);
			await tickNow();
		}
	}

	function reconnectFailedNotices(sessionId?: string) {
		return notify.mock.calls.filter(
			([, , noticeSessionId, , , reason]) =>
				reason === "reconnect_failed" && (sessionId === undefined || noticeSessionId === sessionId),
		);
	}

	function reconnectedNotices() {
		return notify.mock.calls.filter(([, event]) => event === "telegram_session_reconnected");
	}

	function reconnectingNotices(sessionId?: string) {
		return notify.mock.calls.filter(
			([, , noticeSessionId, , , reason]) =>
				reason === "reconnecting" && (sessionId === undefined || noticeSessionId === sessionId),
		);
	}

	function markWrites() {
		return databaseUpdate.mock.calls.filter(([values]) => typeof values.disconnect_reason === "string");
	}

	function markClears() {
		return databaseUpdate.mock.calls.filter(([values]) => values.disconnect_reason === null);
	}

	function createCallsOf(sessionId: string): number {
		return vi.mocked(TelegramClientService.create).mock.calls.filter(([calledId]) => calledId === sessionId).length;
	}

	function addHealthySessions(count: number): void {
		for (let index = 0; index < count; index++) addPooledSession(`healthy-${index}`);
	}

	beforeEach(() => {
		prepareWatchdogEnvironment();
		watchdog = new TelegramSessionWatchdog();
		vi.spyOn(console, "warn").mockImplementation(() => {});
		pooledSessionIds.clear();
		reconnectedNoticeAccepted = true;
		reconnectFailedNoticeAccepted = true;
		notify.mockImplementation(async (_callbackUrl, event, _sessionId, _telegramUserId, _status, reason) => {
			if (event === "telegram_session_reconnected") return reconnectedNoticeAccepted;
			if (reason === "reconnect_failed") return reconnectFailedNoticeAccepted;
			return true;
		});
		vi.mocked(TelegramClientService.getPooledSessionIds).mockImplementation(() => [...pooledSessionIds]);
		vi.mocked(TelegramClientService.getFromPool).mockImplementation(
			(sessionId: string) => (pooledSessionIds.has(sessionId) ? (sessions.get(sessionId)!.client as never) : undefined),
		);
		vi.mocked(TelegramClientService.addToPool).mockImplementation((sessionId) => {
			pooledSessionIds.add(sessionId);
		});
		vi.mocked(TelegramClientService.removeFromPool).mockImplementation((sessionId) => {
			pooledSessionIds.delete(sessionId);
			return true;
		});
	});

	afterEach(() => {
		watchdog.stop();
		vi.mocked(TelegramClientService.addToPool).mockReset();
		vi.mocked(TelegramClientService.removeFromPool).mockReset();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	describe("a pooled session whose connection is dead", () => {
		it("is reconnected on the same client at once, without closing, removing or ending it", async () => {
			const dead = addDeadSession("dead");
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(TelegramClientService.create).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("dead")).toBe(true);
		});

		it("is not ended after three minutes of a dead connection", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(3);

			expect(dead.connect).toHaveBeenCalledTimes(2);
			expect(invalidate).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
		});

		it("sends no failure or reconnected notice and writes no mark when the first attempt connects", async () => {
			const dead = addDeadSession("dead");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(reconnectFailedNotices()).toHaveLength(0);
			expect(reconnectedNotices()).toHaveLength(0);
			expect(reconnectingNotices("dead")).toHaveLength(1);
			expect(databaseUpdate).not.toHaveBeenCalled();
			expect(markWrites()).toHaveLength(0);
			expect(rowOf("dead").disconnect_reason ?? null).toBeNull();
		});

		it("is told to Chat-X as reconnecting on the first failed attempt only, with the mark written first for an active row without one", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(reconnectFailedNotices("dead")[0]).toEqual([
				"https://example.com/dead",
				"telegram_session_disconnected",
				"dead",
				"user-dead",
				expect.any(String),
				"reconnect_failed",
			]);
			expect(markWrites()).toHaveLength(1);
			expect(markWrites()[0][0]).toMatchObject({ disconnect_reason: "ECONNREFUSED" });
			const markCondition = new PgDialect().sqlToQuery(markWrites()[0][1]);
			expect(markCondition.sql).toContain('"disconnect_reason" is null');
			expect(markCondition.params).toContain("active");

			await tickEveryMinute(2);

			expect(dead.connect).toHaveBeenCalledTimes(2);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(markWrites()).toHaveLength(1);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is not attempted again before two minutes passed since the last attempt started", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(1);

			await vi.advanceTimersByTimeAsync(30_000);
			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);

			await vi.advanceTimersByTimeAsync(30_000);
			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(2);
		});

		it("is not started a second time while its first attempt is still running two minutes later", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			notify.mockImplementation(async (_callbackUrl, _event, _sessionId, _telegramUserId, _status, reason) =>
				reason === "reconnect_failed" ? new Promise<boolean>(() => {}) : true,
			);
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);

			await vi.advanceTimersByTimeAsync(2 * MINUTE_MS + 10_000);
			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is not handed over while its in-place connect is still running at ticks every ten seconds, and stays pooled and connected once the connect succeeds", async () => {
			const dead = addDeadSession("dead");
			let finishConnect: () => void = () => {};
			dead.connect.mockImplementation(
				() =>
					new Promise<void>((resolve) => {
						dead.connectionDead = false;
						dead.connected = false;
						finishConnect = () => {
							dead.connected = true;
							resolve();
						};
					}),
			);
			addHealthySessions(2);

			await tickNow();
			for (let tick = 0; tick < 3; tick++) {
				await vi.advanceTimersByTimeAsync(10_000);
				await tickNow();
			}

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();

			finishConnect();
			await vi.advanceTimersByTimeAsync(0);
			await vi.advanceTimersByTimeAsync(0);

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("dead")).toBe(true);
			expect(dead.client.isConnected()).toBe(true);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is attempted at once when the connection is lost again less than two minutes after the last attempt started", async () => {
			const dead = addDeadSession("dead");
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);

			dead.connectionDead = true;
			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(2);
		});

		it("is attempted at minute 0, 2, 4, 8, 15, 30, 60 and 90 while its connect keeps failing, and kept", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);
			const attemptMinutes: number[] = [];

			await tickNow();
			if (dead.connect.mock.calls.length === 1) attemptMinutes.push(0);
			for (let minute = 1; minute <= 90; minute++) {
				const attemptsBefore = dead.connect.mock.calls.length;
				await tickEveryMinute(1);
				if (dead.connect.mock.calls.length > attemptsBefore) attemptMinutes.push(minute);
			}

			expect(attemptMinutes).toEqual([0, 2, 4, 8, 15, 30, 60, 90]);
			expect(invalidate).not.toHaveBeenCalled();
			expect(reconnectFailedNotices("dead")).toHaveLength(1);
		});

		it("connects the same pooled client in place at each failed attempt", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(8);

			expect(dead.connect).toHaveBeenCalledTimes(4);
			expect(TelegramClientService.create).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("keeps a pooled session whose in-place connect failed in the pool across ticks and connects it again in place at minute 2", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);
			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("dead")).toBe(true);

			dead.connect.mockImplementation(async () => {
				dead.connectionDead = false;
				dead.connected = true;
			});
			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(2);
			expect(TelegramClientService.create).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("does not carry two failed probe checks from before the connection died into its reconnect attempts", async () => {
			const fading = addPooledSession("fading");
			fading.probeError = new Error("authorization probe timed out");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			fading.probeError = undefined;
			fading.connectionDead = true;
			failToConnect(fading);
			await tickEveryMinute(1);

			expect(fading.connect).toHaveBeenCalledTimes(1);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(2);

			expect(fading.connect).toHaveBeenCalledTimes(2);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(2);

			expect(fading.connect).toHaveBeenCalledTimes(3);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("starts an attempt at minute 2 and 4 although the ticks before it took time to answer", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);
			const slowProbe = sessions.get("healthy-0")!;

			slowProbe.probeDelayMs = 20_000;
			void runTick(watchdog);
			await vi.advanceTimersByTimeAsync(25_000);

			expect(dead.connect).toHaveBeenCalledTimes(1);

			slowProbe.probeDelayMs = 0;
			await vi.advanceTimersByTimeAsync(35_000);
			await tickNow();
			await vi.advanceTimersByTimeAsync(MINUTE_MS);
			slowProbe.probeDelayMs = 20_000;
			void runTick(watchdog);
			await vi.advanceTimersByTimeAsync(25_000);

			expect(dead.connect).toHaveBeenCalledTimes(2);

			slowProbe.probeDelayMs = 0;
			await vi.advanceTimersByTimeAsync(35_000);
			await tickNow();
			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(3);
		});

		it("reports the probe error of a failed attempt although a new tick cleared the recorded errors while the client was closing", async () => {
			const dead = addDeadSession("dead");
			dead.probeError = Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" });
			dead.destroy.mockImplementation(
				() => new Promise<void>((resolve) => setTimeout(resolve, 90_000)),
			);
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);
			await vi.advanceTimersByTimeAsync(40_000);

			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(markWrites()).toHaveLength(1);
			expect(markWrites()[0][0]).toMatchObject({ disconnect_reason: "ECONNRESET" });
		});

		it("counts a connect that succeeds followed by a probe that fails as a failed attempt", async () => {
			const dead = addDeadSession("dead");
			dead.probeError = new Error("authorization probe timed out");
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("dead", dead.client);
			expect(dead.destroy).toHaveBeenCalledTimes(1);
			expect(pooledSessionIds.has("dead")).toBe(false);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("counts a connect that fails as one failed attempt and keeps the dead client in the pool, connecting that same client again at the next attempt", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(1);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("dead")).toBe(true);

			await tickEveryMinute(2);

			expect(dead.connect).toHaveBeenCalledTimes(2);
			expect(TelegramClientService.create).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(2);
			await tickEveryMinute(3);

			expect(dead.connect).toHaveBeenCalledTimes(3);

			await tickEveryMinute(1);

			expect(dead.connect).toHaveBeenCalledTimes(4);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("ends the session at once when the connect answers with a logged out error", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead, revokedSession());
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(20_000);

			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"dead",
				"SESSION_REVOKED",
				expect.objectContaining({ trigger: "reconnect" }),
			);
		});

		it("stops without closing the pooled client when the session ended while the connect was running", async () => {
			const dead = addDeadSession("dead");
			let finishConnect: () => void = () => {};
			dead.connect.mockImplementation(
				() =>
					new Promise<void>((resolve) => {
						dead.connectionDead = false;
						dead.connected = false;
						finishConnect = () => {
							dead.connectionDead = false;
							dead.connected = true;
							resolve();
						};
					}),
			);
			addHealthySessions(2);

			await tickNow();
			const probesBeforeConnectReturned = dead.probeCount;
			vi.mocked(TelegramClientService.hasEnded).mockReturnValue(true);
			finishConnect();
			await vi.advanceTimersByTimeAsync(0);
			await vi.advanceTimersByTimeAsync(0);

			expect(dead.destroy).not.toHaveBeenCalled();
			expect(dead.probeCount).toBe(probesBeforeConnectReturned);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
			expect(reconnectedNotices()).toHaveLength(0);
		});
	});

	describe("a pooled session that is neither connected nor dead", () => {
		it("is left alone and not counted on the first tick", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);

			await tickNow();

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(waiting.destroy).not.toHaveBeenCalled();
			expect(waiting.connect).not.toHaveBeenCalled();
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is removed from the pool, closed and reconnected when it is still so a minute after the first tick that saw it", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("waiting", waiting.client);
			expect(waiting.destroy).toHaveBeenCalledTimes(1);
			expect(invalidate).not.toHaveBeenCalled();
			expect(TelegramClientService.create).toHaveBeenCalledWith("waiting");
		});

		it("starts over when it was connected in between", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);

			await tickNow();
			waiting.connected = true;
			await tickEveryMinute(1);
			waiting.connected = false;
			await tickEveryMinute(1);

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(waiting.destroy).not.toHaveBeenCalled();

			await tickEveryMinute(1);

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("waiting", waiting.client);
			expect(waiting.destroy).toHaveBeenCalledTimes(1);
		});
	});

	describe("a pooled session that is neither connected nor dead, with ticks every ten seconds", () => {
		async function tickEveryTenSeconds(times: number): Promise<void> {
			for (let tickNumber = 0; tickNumber < times; tickNumber++) {
				await vi.advanceTimersByTimeAsync(10_000);
				await tickNow();
			}
		}

		it("is never handed over when the library connects it again within 25 seconds", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);

			await tickNow();
			await tickEveryTenSeconds(2);
			await vi.advanceTimersByTimeAsync(5_000);
			await tickNow();

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

			waiting.connected = true;
			await tickEveryTenSeconds(3);

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(waiting.destroy).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("waiting")).toBe(true);
			expect(reconnectingNotices("waiting")).toHaveLength(0);
		});

		it("is handed over once when it is still so 30 seconds after the first tick that saw it", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);

			await tickNow();
			await tickEveryTenSeconds(2);

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

			await tickEveryTenSeconds(1);

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("waiting", waiting.client);
			expect(waiting.destroy).toHaveBeenCalledTimes(1);
			expect(createCallsOf("waiting")).toBe(1);
		});
	});

	describe("a session that drops again right after an in-place reconnect", () => {
		it("gives the library its full grace period again", async () => {
			const waiting = addNeitherConnectedNorDeadSession("waiting");
			addHealthySessions(2);
			const slowProbe = sessions.get("healthy-0")!;
			slowProbe.probeDelayMs = 15_000;
			waiting.connect.mockImplementation(() => {
				waiting.connectionDead = false;
				waiting.connected = false;
				return new Promise<void>((resolve) =>
					setTimeout(() => {
						waiting.connectionDead = false;
						waiting.connected = true;
						resolve();
					}, 12_000),
				);
			});

			await tickNow();
			waiting.connectionDead = true;
			await vi.advanceTimersByTimeAsync(15_000);
			slowProbe.probeDelayMs = undefined;
			expect(waiting.connect).toHaveBeenCalledTimes(1);

			await vi.advanceTimersByTimeAsync(10_000);
			await tickNow();
			await vi.advanceTimersByTimeAsync(5_000);
			expect(waiting.connected).toBe(true);
			expect(pooledSessionIds.has("waiting")).toBe(true);

			waiting.connected = false;
			await vi.advanceTimersByTimeAsync(5_000);
			await tickNow();

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(waiting.destroy).not.toHaveBeenCalled();
		});
	});

	describe("a connected session whose probes stay unanswered", () => {
		function addUnansweredSession(sessionId: string): FakeSession {
			const session = addPooledSession(sessionId);
			session.probeError = new Error("authorization probe timed out");
			session.connect.mockImplementation(() => Promise.reject(refusedConnection()));
			return session;
		}

		it("is closed without being ended after three minutes and three probes, and goes through the reconnect schedule counted from one", async () => {
			const unanswered = addUnansweredSession("unanswered");
			addHealthySessions(2);

			await tickEveryMinute(3);

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

			await tickEveryMinute(1);

			expectHandedOverToReconnect("unanswered");
			expect(unanswered.destroy).toHaveBeenCalledTimes(2);
			expect(createCallsOf("unanswered")).toBe(1);

			await tickEveryMinute(3);

			expect(createCallsOf("unanswered")).toBe(2);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(4);

			expect(createCallsOf("unanswered")).toBe(3);

			await tickEveryMinute(1);

			expect(createCallsOf("unanswered")).toBe(4);
			expect(invalidate).not.toHaveBeenCalled();
		});
	});

	describe("a connected session that reports lost catch-up replies", () => {
		async function reportLostCatchUps(sessionId: string): Promise<void> {
			await (watchdog as unknown as {
				handleReportedProblem: (sessionId: string, kind: string, error: unknown, requestName: string) => Promise<void>;
			}).handleReportedProblem(
				sessionId,
				"catch_up_lost",
				new Error("Catch-up reply lost 2 times in a row"),
				"updates.GetDifference",
			);
		}

		it("is closed and taken out of the pool with a log line, and the next tick connects a new client and pools it", async () => {
			const lossy = addPooledSession("lossy");
			addHealthySessions(2);

			await reportLostCatchUps("lossy");

			expectHandedOverToReconnect("lossy");
			expect(pooledSessionIds.has("lossy")).toBe(false);
			expect(console.warn).toHaveBeenCalledWith(
				`[Watchdog] Session=${TelegramUtils.hashSession("lossy").slice(0, 12)} lost 2 catch-up replies in a row — rebuilding the connection`,
			);
			expect(createCallsOf("lossy")).toBe(0);

			await tickNow();

			expect(createCallsOf("lossy")).toBe(1);
			expect(lossy.connect).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.addToPool).toHaveBeenCalledWith("lossy", lossy.client, "user-lossy");
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is not rebuilt a second time when the new client loses its replies too, but ended by the stall check", async () => {
			const lossy = addPooledSession("lossy");
			lossy.serverPosition = 500;
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(4);
			await reportLostCatchUps("lossy");
			await tickNow();
			expect(pooledSessionIds.has("lossy")).toBe(true);

			await tickEveryMinute(4);
			await reportLostCatchUps("lossy");

			expect(createCallsOf("lossy")).toBe(1);
			expect(TelegramClientService.removeFromPool).toHaveBeenCalledTimes(1);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(2);

			expect(createCallsOf("lossy")).toBe(1);
			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"lossy",
				"receiving_updates_stalled",
				expect.objectContaining({ trigger: "stalled" }),
			);
		});

		it("is left alone while it is being reconnected", async () => {
			const reconnecting = addDeadSession("reconnecting");
			connectNeverSettles(reconnecting);
			addHealthySessions(2);
			await tickNow();

			await reportLostCatchUps("reconnecting");

			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(reconnecting.destroy).not.toHaveBeenCalled();
		});

		it("is attempted at minute 0, 2, 4 and 8 when the new client fails to connect, and is not ended", async () => {
			const lossy = addPooledSession("lossy");
			failToConnect(lossy);
			addHealthySessions(2);
			const attemptMinutes: number[] = [];

			await reportLostCatchUps("lossy");
			await tickNow();
			if (createCallsOf("lossy") === 1) attemptMinutes.push(0);
			expect(reconnectingNotices("lossy")).toHaveLength(0);
			expect(reconnectFailedNotices("lossy")).toHaveLength(1);
			for (let minute = 1; minute <= 8; minute++) {
				const attemptsBefore = createCallsOf("lossy");
				await tickEveryMinute(1);
				if (createCallsOf("lossy") > attemptsBefore) attemptMinutes.push(minute);
			}

			expect(attemptMinutes).toEqual([0, 2, 4, 8]);
			expect(invalidate).not.toHaveBeenCalled();
		});
	});

	describe("a session missing from the pool", () => {
		it("counts a connect that succeeds followed by a probe that fails as a failed attempt, and closes that client without pooling it", async () => {
			const down = addUnpooledSession("down", async () => {
				down.connected = true;
			});
			down.probeError = new Error("authorization probe timed out");
			addHealthySessions(2);

			await tickNow();

			expect(TelegramClientService.create).toHaveBeenCalledWith("down");
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("down")).toBe(false);
			expect(reconnectFailedNotices("down")).toHaveLength(1);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(7);

			expect(createCallsOf("down")).toBe(3);

			await tickEveryMinute(1);

			expect(createCallsOf("down")).toBe(4);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("counts a connect that fails as one failed attempt and adds nothing to the pool", async () => {
			const down = addUnpooledSession("down");
			addHealthySessions(2);

			await tickNow();

			expect(createCallsOf("down")).toBe(1);
			expect(reconnectFailedNotices("down")).toHaveLength(1);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(pooledSessionIds.has("down")).toBe(false);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(7);

			expect(createCallsOf("down")).toBe(3);

			await tickEveryMinute(1);

			expect(createCallsOf("down")).toBe(4);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("is kept and connected again when its attempts fail for 30 minutes and then succeed", async () => {
			const down = addUnpooledSession("down");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(30);
			down.connect.mockImplementation(async () => {
				down.connected = true;
			});
			await tickEveryMinute(31);

			expect(invalidate).not.toHaveBeenCalled();
			expect(pooledSessionIds.has("down")).toBe(true);
			expect(reconnectedNotices()).toHaveLength(1);
			expect(reconnectedNotices()[0][2]).toBe("down");
		});

		it("counts a probe that is rate limited after the connect as reconnected, and tells Chat-X when the row has a mark", async () => {
			const limited = addUnpooledSession("limited", async () => {
				limited.connected = true;
			});
			limited.probeError = floodWait(300);
			markRow("limited");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			expect(TelegramClientService.addToPool).toHaveBeenCalledWith("limited", limited.client, "user-limited");
			expect(reconnectFailedNotices("limited")).toHaveLength(0);
			expect(reconnectedNotices()).toHaveLength(1);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("does not count a connect that is rate limited, but still writes the mark and tells Chat-X, and waits until the limit is over", async () => {
			addUnpooledSession("limited", () => Promise.reject(floodWait(300)));
			addHealthySessions(2);

			await tickNow();

			expect(reconnectFailedNotices("limited")).toHaveLength(1);
			expect(markWrites()).toHaveLength(1);

			await tickEveryMinute(4);

			expect(createCallsOf("limited")).toBe(1);

			await tickEveryMinute(10);

			expect(createCallsOf("limited")).toBeGreaterThan(1);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("writes the mark before it sends the reconnecting notice", async () => {
			addUnpooledSession("down");
			addHealthySessions(2);

			await tickNow();

			const noticeIndex = notify.mock.calls.findIndex(([, , , , , reason]) => reason === "reconnect_failed");
			expect(noticeIndex).toBeGreaterThanOrEqual(0);
			expect(markWrites()).toHaveLength(1);
			expect(databaseUpdate.mock.invocationCallOrder[0]).toBeLessThan(notify.mock.invocationCallOrder[noticeIndex]);
		});

		it("sends a reconnecting notice again at the next tick when Chat-X did not accept it, and stops once it did", async () => {
			addUnpooledSession("down");
			addHealthySessions(2);
			reconnectFailedNoticeAccepted = false;

			await tickNow();

			expect(reconnectFailedNotices("down")).toHaveLength(1);

			await tickEveryMinute(1);

			expect(reconnectFailedNotices("down")).toHaveLength(2);

			reconnectFailedNoticeAccepted = true;
			await tickEveryMinute(1);
			const noticesOnceAccepted = reconnectFailedNotices("down").length;
			await tickEveryMinute(2);

			expect(reconnectFailedNotices("down")).toHaveLength(noticesOnceAccepted);
			expect(markWrites()).toHaveLength(1);
		});

		it("sends one reconnecting notice again after a restart when the row already has a mark, without writing the mark again", async () => {
			addUnpooledSession("down");
			markRow("down", "unreachable");
			addHealthySessions(2);

			await tickNow();

			expect(reconnectFailedNotices("down")).toHaveLength(1);
			expect(markWrites()).toHaveLength(0);
		});

		it("is told to Chat-X as reconnecting at the second tick it is not connected, even when its queue turn has not come", async () => {
			notify.mockImplementation(async (_callbackUrl, _event, _sessionId, _telegramUserId, _status, reason) =>
				reason === "reconnecting" ? new Promise<boolean>(() => {}) : true,
			);
			for (let index = 0; index < 11; index++) {
				addUnpooledSession(`down-${index}`, () => new Promise(() => {}));
			}

			await tickNow();

			expect(createCallsOf("down-10")).toBe(0);
			expect(reconnectFailedNotices("down-10")).toHaveLength(0);

			await tickEveryMinute(1);

			expect(createCallsOf("down-10")).toBe(0);
			expect(reconnectFailedNotices("down-10")).toHaveLength(1);
			expect(rowOf("down-10").disconnect_reason).toBeTruthy();
		});
	});

	describe("the reconnect queue", () => {
		it("tries every one of fifty sessions that cannot connect, never more than ten at the same time", async () => {
			let connectingNow = 0;
			let mostConnectingAtOnce = 0;
			const triedSessionIds = new Set<string>();
			for (let index = 0; index < 50; index++) {
				const sessionId = `down-${index}`;
				addUnpooledSession(sessionId, () => {
					connectingNow++;
					mostConnectingAtOnce = Math.max(mostConnectingAtOnce, connectingNow);
					triedSessionIds.add(sessionId);
					return new Promise((_resolve, reject) => {
						setTimeout(() => {
							connectingNow--;
							reject(refusedConnection());
						}, 25_000);
					});
				});
			}

			await tickNow();
			await vi.advanceTimersByTimeAsync(5 * 25_000 + 1_000);

			expect(triedSessionIds.size).toBe(50);
			expect(mostConnectingAtOnce).toBe(10);
		});

		it("forgets when the last attempt of a session started once its row is gone, so a returning row is attempted at once", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			const row = rowOf("dead");
			sessionRows.splice(sessionRows.indexOf(row), 1);
			await tickEveryMinute(1);
			sessionRows.push(row);
			dead.connectionDead = true;
			await vi.advanceTimersByTimeAsync(30_000);
			await tickNow();

			expect(dead.connect).toHaveBeenCalledTimes(2);
		});

		it("starts a session that was never tried before the ones tried two minutes ago, longest waiting first", async () => {
			const attempts = new Map<string, number>();
			for (let index = 0; index < 10; index++) {
				const sessionId = `down-${index}`;
				addUnpooledSession(sessionId, () => {
					attempts.set(sessionId, (attempts.get(sessionId) ?? 0) + 1);
					return attempts.get(sessionId) === 1
						? new Promise((_resolve, reject) => {
								setTimeout(() => reject(refusedConnection()), 1_000);
							})
						: new Promise(() => {});
				});
			}
			const late = addPooledSession("late");
			connectNeverSettles(late);

			await tickNow();
			await vi.advanceTimersByTimeAsync(121_000);
			late.connectionDead = true;
			await tickNow();

			expect(late.connect).toHaveBeenCalledTimes(1);
			expect(attempts.get("down-0")).toBe(2);
			expect(attempts.get("down-8")).toBe(2);
			expect(attempts.get("down-9")).toBe(1);
		});
	});

	describe("a session waiting for its reconnect to start", () => {
		const isReconnecting = (sessionId: string) => TelegramClientService.isReconnecting(sessionId);

		beforeEach(() => {
			watchdog.start();
		});

		// The hand-over happens in the probe round, but the reconnect only starts
		// after the slowest probe of that round, ten seconds later.
		async function handOverWhileAnotherProbeIsSlow(): Promise<FakeSession> {
			const lost = addNeitherConnectedNorDeadSession("lost");
			addPooledSession("slow").probeDelayMs = 10_000;
			void runTick(watchdog);
			await vi.advanceTimersByTimeAsync(31_000);
			void runTick(watchdog);
			await vi.advanceTimersByTimeAsync(1_000);
			expect(pooledSessionIds.has("lost")).toBe(false);
			expect(createCallsOf("lost")).toBe(0);
			return lost;
		}

		function addQueuedSessions(): void {
			for (let index = 0; index < 11; index++) {
				addUnpooledSession(`down-${index}`, () => new Promise(() => {}));
			}
		}

		it("is reported as reconnecting once it is out of the pool, before its reconnect starts", async () => {
			const lost = await handOverWhileAnotherProbeIsSlow();
			connectNeverSettles(lost);

			expect(isReconnecting("lost")).toBe(true);

			await vi.advanceTimersByTimeAsync(10_000);

			expect(createCallsOf("lost")).toBe(1);
			expect(isReconnecting("lost")).toBe(true);
		});

		it("is no longer reported as reconnecting once its reconnect succeeds", async () => {
			await handOverWhileAnotherProbeIsSlow();
			expect(isReconnecting("lost")).toBe(true);

			await vi.advanceTimersByTimeAsync(10_000);

			expect(pooledSessionIds.has("lost")).toBe(true);
			expect(isReconnecting("lost")).toBe(false);
		});

		it("is no longer reported as reconnecting when it is logged out before its reconnect starts", async () => {
			await handOverWhileAnotherProbeIsSlow();
			expect(isReconnecting("lost")).toBe(true);

			vi.mocked(TelegramClientService.hasEnded).mockImplementation((sessionId) => sessionId === "lost");
			rowOf("lost").status = "disconnecting";

			expect(isReconnecting("lost")).toBe(false);
		});

		it("is no longer reported as reconnecting when its row is gone by the time the reconnects are picked", async () => {
			await handOverWhileAnotherProbeIsSlow();
			expect(isReconnecting("lost")).toBe(true);

			sessionRows.splice(sessionRows.indexOf(rowOf("lost")), 1);
			await vi.advanceTimersByTimeAsync(10_000);

			expect(createCallsOf("lost")).toBe(0);
			expect(isReconnecting("lost")).toBe(false);
		});

		it("is no longer reported as reconnecting when no server name is set, since nothing would reconnect it", async () => {
			const serverName = process.env.SERVER_NAME;
			try {
				await handOverWhileAnotherProbeIsSlow();
				expect(isReconnecting("lost")).toBe(true);

				process.env.SERVER_NAME = "";
				await vi.advanceTimersByTimeAsync(10_000);

				expect(isReconnecting("lost")).toBe(false);
			} finally {
				process.env.SERVER_NAME = serverName;
			}
		});

		it("is still reported as reconnecting at minute 20 while its reconnect keeps failing", async () => {
			invalidate.mockImplementation(async (sessionId) => {
				rowOf(sessionId).status = "disconnecting";
				return true;
			});
			addUnpooledSession("down");
			addHealthySessions(2);

			await vi.advanceTimersByTimeAsync(20 * MINUTE_MS);

			expect(createCallsOf("down")).toBeGreaterThan(3);
			expect(isReconnecting("down")).toBe(true);
		});

		it("is reported as reconnecting while it waits in the queue for a free slot", async () => {
			addQueuedSessions();

			await tickNow();

			expect(createCallsOf("down-9")).toBe(1);
			expect(createCallsOf("down-10")).toBe(0);
			expect(isReconnecting("down-10")).toBe(true);
		});

		it("is no longer reported as reconnecting when it is logged out while queued", async () => {
			addQueuedSessions();
			await tickNow();
			expect(isReconnecting("down-10")).toBe(true);

			vi.mocked(TelegramClientService.hasEnded).mockImplementation((sessionId) => sessionId === "down-10");

			expect(isReconnecting("down-10")).toBe(false);
		});

		it("is no longer reported as reconnecting once a later tick no longer queues it", async () => {
			addQueuedSessions();
			await tickNow();
			expect(isReconnecting("down-10")).toBe(true);

			sessionRows.splice(sessionRows.indexOf(rowOf("down-10")), 1);
			await vi.advanceTimersByTimeAsync(30_000);
			await tickNow();

			expect(createCallsOf("down-10")).toBe(0);
			expect(isReconnecting("down-10")).toBe(false);
		});
	});

	describe("when more than half of the active sessions are not connected", () => {
		it("attempts on the same schedule, ends nobody before 24 hours and tells Chat-X once per session", async () => {
			addHealthySessions(4);
			for (let index = 0; index < 6; index++) addUnpooledSession(`down-${index}`);

			await tickNow();
			await tickEveryMinute(30);

			for (let index = 0; index < 6; index++) {
				expect(createCallsOf(`down-${index}`)).toBe(6);
			}

			await vi.advanceTimersByTimeAsync((24 * 60 - 31) * MINUTE_MS);
			await tickNow();

			expect(invalidate).not.toHaveBeenCalled();
			expect(reconnectFailedNotices()).toHaveLength(6);
		});
	});

	describe("a reconnect attempt that outlasts its deadline", () => {
		it("counts a connect that never settles as a failed attempt after 45 seconds, and ends the session at the first such attempt after 24 hours with the timeout reason", async () => {
			const dead = addDeadSession("dead");
			connectNeverSettles(dead);
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(44_000);

			expect(reconnectFailedNotices("dead")).toHaveLength(0);

			await vi.advanceTimersByTimeAsync(1_000);

			expect(reconnectFailedNotices("dead")).toHaveLength(1);
			expect(invalidate).not.toHaveBeenCalled();

			await tickEveryMinute(2);
			await vi.advanceTimersByTimeAsync(45_000);

			expect(createCallsOf("dead")).toBe(1);
			expect(invalidate).not.toHaveBeenCalled();

			await vi.advanceTimersByTimeAsync(24 * 60 * MINUTE_MS);
			await tickNow();
			await vi.advanceTimersByTimeAsync(45_000);

			expect(createCallsOf("dead")).toBe(2);
			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"dead",
				"connect_timeout",
				expect.objectContaining({ trigger: "reconnect" }),
			);
		});

		it("removes a pooled client that times out from the pool and destroys it", async () => {
			const dead = addDeadSession("dead");
			connectNeverSettles(dead);
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(44_000);

			expect(dead.destroy).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();

			await vi.advanceTimersByTimeAsync(1_000);

			expect(TelegramClientService.removeFromPool).toHaveBeenCalledWith("dead", dead.client);
			expect(dead.destroy).toHaveBeenCalledTimes(1);
			expect(pooledSessionIds.has("dead")).toBe(false);
			expect(invalidate).not.toHaveBeenCalled();
		});

		it("destroys the client it created when its connect never settles, at 45 seconds, and never pools it", async () => {
			const down = addUnpooledSession("down", () => new Promise<void>(() => {}));
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(44_000);

			expect(reconnectFailedNotices("down")).toHaveLength(0);
			expect(down.destroy).not.toHaveBeenCalled();

			await vi.advanceTimersByTimeAsync(1_000);

			expect(reconnectFailedNotices("down")).toHaveLength(1);
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(down.probeCount).toBe(0);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
		});

		it("leaves no created client alive after three attempts whose connect never settles", async () => {
			const createdClients: { connect: Mock; destroy: Mock }[] = [];
			addSession("down", 100, 100).connected = false;
			vi.mocked(TelegramClientService.create).mockImplementation(() => {
				const createdClient = {
					connect: vi.fn(() => new Promise<void>(() => {})),
					destroy: vi.fn(async () => {}),
				};
				createdClients.push(createdClient);
				return createdClient as never;
			});
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(45_000);
			await tickEveryMinute(2);
			await vi.advanceTimersByTimeAsync(45_000);
			await tickEveryMinute(2);
			await vi.advanceTimersByTimeAsync(45_000);

			expect(createdClients).toHaveLength(3);
			expect(new Set(createdClients).size).toBe(3);
			for (const createdClient of createdClients) {
				expect(createdClient.connect).toHaveBeenCalledTimes(1);
				expect(createdClient.destroy).toHaveBeenCalledTimes(1);
			}
		});

		it("connects the created client again for each credential retry and destroys it once, keeping the Telegram code as the reason", async () => {
			const down = addUnpooledSession("down", () => Promise.reject(revokedSession()));
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(20_000);

			expect(createCallsOf("down")).toBe(1);
			expect(down.connect).toHaveBeenCalledTimes(3);
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"down",
				"SESSION_REVOKED",
				expect.objectContaining({ trigger: "reconnect" }),
			);
		});
	});

	describe("a reconnect whose connect is slow to report a credential error", () => {
		it("limits each connect to 45 seconds on its own, so three tries of 20 seconds still end with the Telegram code", async () => {
			const down = addUnpooledSession(
				"down",
				() => new Promise<void>((_resolve, reject) => setTimeout(() => reject(revokedSession()), 20_000)),
			);
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(90_000);

			expect(down.connect).toHaveBeenCalledTimes(3);
			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"down",
				"SESSION_REVOKED",
				expect.objectContaining({ trigger: "reconnect" }),
			);
		});
	});

	describe("a reconnect whose probe returns a credential error", () => {
		it("ends the session with the Telegram code when the re-probes confirm it, closing the client", async () => {
			const down = addUnpooledSession("down", async () => {
				down.connected = true;
			});
			down.probeError = revokedSession();
			addHealthySessions(2);

			await tickNow();

			expect(invalidate).not.toHaveBeenCalled();

			await vi.advanceTimersByTimeAsync(10_000);

			expect(down.probeCount).toBe(3);
			expect(invalidate).toHaveBeenCalledTimes(1);
			expect(invalidate).toHaveBeenCalledWith(
				"down",
				"SESSION_REVOKED",
				expect.objectContaining({ trigger: "reconnect" }),
			);
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
		});

		it("counts the reconnect as successful when a re-probe passes: pooled, no end, reconnected notice follows", async () => {
			const down = addUnpooledSession("down", async () => {
				down.connected = true;
			});
			down.probeError = revokedSession();
			setTimeout(() => {
				down.probeError = undefined;
			}, 2_000);
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(5_000);

			expect(invalidate).not.toHaveBeenCalled();
			expect(down.destroy).not.toHaveBeenCalled();
			expect(TelegramClientService.addToPool).toHaveBeenCalledWith("down", down.client, "user-down");
			expect(reconnectFailedNotices("down")).toHaveLength(0);
		});
	});

	describe("a reconnect whose session ends while the probe is running", () => {
		it("closes the client without pooling it and sends no reconnected notice", async () => {
			const down = addUnpooledSession("down", async () => {
				down.connected = true;
			});
			down.probeDelayMs = 10_000;
			markRow("down");
			addHealthySessions(2);

			await tickNow();
			vi.mocked(TelegramClientService.hasEnded).mockReturnValue(true);
			await vi.advanceTimersByTimeAsync(10_000);

			expect(down.probeCount).toBe(1);
			expect(down.destroy).toHaveBeenCalledTimes(1);
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
			expect(reconnectedNotices()).toHaveLength(0);
		});

		it("leaves a pooled client to the end of the session instead of closing it", async () => {
			const dead = addDeadSession("dead");
			dead.probeDelayMs = 10_000;
			markRow("dead");
			addHealthySessions(2);

			await tickNow();
			vi.mocked(TelegramClientService.hasEnded).mockReturnValue(true);
			await vi.advanceTimersByTimeAsync(10_000);

			expect(dead.probeCount).toBe(1);
			expect(dead.destroy).not.toHaveBeenCalled();
			expect(TelegramClientService.removeFromPool).not.toHaveBeenCalled();
			expect(TelegramClientService.addToPool).not.toHaveBeenCalled();
			expect(reconnectedNotices()).toHaveLength(0);
		});
	});

	describe("the reason of a reconnect that connects but gets no probe answer", () => {
		it("is no_response, not unreachable, because the connection was made", async () => {
			const down = addUnpooledSession("down", async () => {
				down.connected = true;
			});
			down.probeDelayMs = 60_000;
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(15_000);

			expect(markWrites()).toHaveLength(1);
			expect(markWrites()[0][0].disconnect_reason).toBe("no_response");
			expect(rowOf("down").disconnect_reason).toBe("no_response");
			expect(reconnectFailedNotices("down")).toHaveLength(1);
		});
	});

	describe("a session that is connected again", () => {
		it("is told to Chat-X once, and its mark is cleared once Chat-X accepted", async () => {
			addDeadSession("dead");
			markRow("dead");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);
			await tickEveryMinute(1);

			expect(reconnectedNotices()).toHaveLength(1);
			expect(reconnectedNotices()[0]).toEqual([
				"https://example.com/dead",
				"telegram_session_reconnected",
				"dead",
				"user-dead",
				"reconnected",
				"reconnected",
			]);
			expect(markClears()).toHaveLength(1);
			expect(rowOf("dead").disconnect_reason).toBeNull();
			expect(reconnectFailedNotices()).toHaveLength(0);
		});

		it("keeps its mark and is told again at every tick until Chat-X accepts", async () => {
			addDeadSession("dead");
			markRow("dead");
			addHealthySessions(2);
			reconnectedNoticeAccepted = false;

			await tickNow();
			await tickEveryMinute(2);

			expect(reconnectedNotices().length).toBeGreaterThanOrEqual(2);
			expect(markClears()).toHaveLength(0);
			expect(rowOf("dead").disconnect_reason).toBe("ECONNREFUSED");

			reconnectedNoticeAccepted = true;
			await tickEveryMinute(1);
			const noticesOnceAccepted = reconnectedNotices().length;
			await tickEveryMinute(2);

			expect(markClears()).toHaveLength(1);
			expect(reconnectedNotices()).toHaveLength(noticesOnceAccepted);
		});

		it("is not told while the attempt that connected it is still running, and is told once that attempt has finished", async () => {
			const dead = addDeadSession("dead");
			markRow("dead");
			dead.probeDelayMs = 10_000;
			addHealthySessions(2);

			await tickNow();
			await vi.advanceTimersByTimeAsync(5_000);
			await tickNow();

			expect(reconnectedNotices()).toHaveLength(0);
			expect(markClears()).toHaveLength(0);

			await vi.advanceTimersByTimeAsync(10_000);
			await tickEveryMinute(1);

			expect(reconnectedNotices()).toHaveLength(1);
			expect(markClears()).toHaveLength(1);
		});

		it("is not told for an old active row without a reason that stays connected, and nothing is written", async () => {
			addPooledSession("old-without-reason");
			addPooledSession("old-with-empty-reason");
			rowOf("old-with-empty-reason").disconnect_reason = null;
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(2);

			expect(notify).not.toHaveBeenCalled();
			expect(databaseUpdate).not.toHaveBeenCalled();
		});

		it("is not told for a row that has a mark but no callback address, and its mark stays", async () => {
			addPooledSession("without-address");
			rowOf("without-address").callback_url = "";
			markRow("without-address");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(2);

			expect(reconnectedNotices()).toHaveLength(0);
			expect(markClears()).toHaveLength(0);
			expect(rowOf("without-address").disconnect_reason).toBe("ECONNREFUSED");
		});

		it("is told after a restart, when the row has a mark and the session is connected at the first tick", async () => {
			addPooledSession("running");
			markRow("running", "unreachable");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(1);

			expect(reconnectedNotices()).toHaveLength(1);
			expect(reconnectedNotices()[0][2]).toBe("running");
			expect(markClears()).toHaveLength(1);
		});

		it("starts a new round when the connection is lost again: another reconnecting notice and the failure count from one", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			dead.connect.mockImplementation(async () => {
				dead.connectionDead = false;
				dead.connected = true;
			});
			await tickEveryMinute(2);
			await tickEveryMinute(1);

			expect(reconnectedNotices()).toHaveLength(1);
			expect(reconnectFailedNotices("dead")).toHaveLength(1);

			dead.connectionDead = true;
			failToConnect(dead);
			await tickEveryMinute(3);

			expect(reconnectFailedNotices("dead")).toHaveLength(2);
			expect(markWrites()).toHaveLength(2);
			expect(invalidate).not.toHaveBeenCalled();
		});
	});

	describe("the reconnecting notice that Chat-X ignores", () => {
		it("is sent once before the first attempt of a pooled session and not before the second and third attempt", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();

			expect(reconnectingNotices("dead")).toHaveLength(1);
			expect(reconnectingNotices("dead")[0]).toEqual([
				"https://example.com/dead",
				"telegram_session_disconnected",
				"dead",
				"user-dead",
				expect.any(String),
				"reconnecting",
			]);
			const noticeCallIndex = notify.mock.calls.indexOf(reconnectingNotices("dead")[0]);
			expect(notify.mock.invocationCallOrder[noticeCallIndex]).toBeLessThan(dead.connect.mock.invocationCallOrder[0]);

			await tickEveryMinute(2);
			await tickEveryMinute(2);

			expect(dead.connect).toHaveBeenCalledTimes(3);
			expect(reconnectingNotices("dead")).toHaveLength(1);
		});

		it("is sent once before the first attempt of a session missing from the pool and not before the second and third attempt", async () => {
			addUnpooledSession("down");
			addHealthySessions(2);

			await tickNow();
			await tickEveryMinute(2);
			await tickEveryMinute(2);

			expect(createCallsOf("down")).toBe(3);
			expect(reconnectingNotices("down")).toHaveLength(1);
		});

		it("is sent once again when the connection is lost again after the session was connected", async () => {
			const dead = addDeadSession("dead");
			failToConnect(dead);
			addHealthySessions(2);

			await tickNow();
			dead.connect.mockImplementation(async () => {
				dead.connectionDead = false;
				dead.connected = true;
			});
			await tickEveryMinute(2);
			await tickEveryMinute(1);

			expect(reconnectedNotices()).toHaveLength(1);
			expect(reconnectingNotices("dead")).toHaveLength(1);

			dead.connectionDead = true;
			failToConnect(dead);
			await tickEveryMinute(3);

			expect(reconnectingNotices("dead")).toHaveLength(2);
		});
	});
});
