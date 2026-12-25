import { Api } from "teleproto";
import { eq, and, inArray, isNull } from "drizzle-orm";
import { TelegramClientService } from "./TelegramClientService";
import {
	TelegramUtils,
	LOST_CATCH_UP_REPLIES_BEFORE_REBUILD,
	type SessionProblemKind,
} from "./TelegramUtils";
import { DatabaseClient } from "../database/DatabaseClient";
import { SessionStatus } from "../database/constants/SessionStatus";
import { SessionCallbackService } from "../services/SessionCallbackService";
import { SessionDisconnectReason, SessionEndTrigger } from "./SessionDisconnectReason";
import { telegramSessions } from "../database/schema";

interface TelegramSessionRecord {
	id: bigint;
	session_id: string;
	telegram_user_id: string;
	callback_url: string;
	status: string;
	disconnect_reason: string | null;
}

/**
 * Periodically scans the session pool and the database to keep live
 * Telegram connections in a healthy state.
 *
 * Three scenarios are handled on every tick:
 *
 * 1. **Stale pool entry** — a session is pooled but the user has logged out
 *    (e.g. revoked from another device). The session is ended: the database
 *    record is marked as disconnecting and Chat-X is told. A pooled session
 *    that is connected but stays unanswered for several minutes is not ended:
 *    its client is closed and the session is reconnected like a dead one.
 *
 * 2. **Stalled session** — a session is pooled and authorized, but its update
 *    position stays behind the server for several minutes. It is reconnected
 *    once with a fresh client, without telling Chat-X; if it stalls again
 *    before the fresh client has received an update, it is ended. A rebuild
 *    after lost catch-up replies counts as that one reconnect. Nothing is
 *    done while most of the pool is behind, which points to a Telegram issue
 *    rather than to one session.
 *
 * 3. **Session that is not connected** — a session is active in the database
 *    but absent from the pool (e.g. the process crashed and restarted without
 *    a full restore) or pooled with a dead connection. It is reconnected in
 *    place at minute 0, 2, 4, 8, 15, 30 and then every 30 minutes, each
 *    attempt being a connect plus one probe, and ended at the first attempt
 *    that fails 24 hours or more after the first failed one, or at once on a
 *    credential error. Chat-X is told once when
 *    the first attempt fails and once when the session is connected again. A
 *    session already marked disconnecting is not reconnected: only its end
 *    callback is sent again until Chat-X accepts it.
 *
 * The check interval is controlled by `WATCHDOG_INTERVAL_SECONDS` in the
 * environment file (default: 60 seconds).
 */
const REVOKE_AFTER_FAILING_MS = 3 * 60_000;
const REVOKE_AFTER_FAILED_CHECKS = 3;

const MAX_CONCURRENT_RECONNECTS = 10;
const SLOW_RECONNECT_MS = 3 * 60_000;
const RECONNECT_DELAYS_MS = [2, 2, 4, 7, 15, 30].map((minutes) => minutes * 60_000);
const RECONNECT_GIVE_UP_AFTER_MS = 24 * 60 * 60_000;
const RECONNECT_ATTEMPT_DEADLINE_MS = 45_000;
const RECONNECT_TIMEOUT_MESSAGE = `Connection to Telegram timed out after ${RECONNECT_ATTEMPT_DEADLINE_MS / 1000}s`;
const LIBRARY_RECONNECT_GRACE_MS = 30_000;

/** A count of 0 means only flood waits so far, which wait like the first failure. */
function reconnectDelayMs(failedAttempts: number): number {
	return RECONNECT_DELAYS_MS[Math.min(Math.max(failedAttempts, 1), RECONNECT_DELAYS_MS.length) - 1];
}

const STALL_CONFIRM_MS = 5 * 60_000;
const TICK_OVERRUN_LOG_INTERVAL_MS = 5 * 60_000;
const REPEATED_LOG_INTERVAL_MS = 10 * 60_000;

/**
 * Upper bound for a single authorization probe. A hung probe would otherwise
 * stall the entire watchdog, since ticks are serialised by the `busy` guard.
 */
const PROBE_TIMEOUT_MS = 15_000;

/**
 * Credential errors (logged out, revoked session, invalid/duplicated auth
 * key) are definitive verdicts from Telegram, so they get a short bounded
 * confirmation — at most {@link CREDENTIAL_MAX_RETRIES} retries spaced
 * {@link CREDENTIAL_RETRY_DELAY_MS} apart — after which the session is
 * ended through {@link TelegramClientService.invalidate}, which marks the
 * session disconnecting first and then tells Chat-X. Until Chat-X accepts,
 * only the callback is sent again on the next tick; the confirmation is not
 * repeated.
 */
const CREDENTIAL_MAX_RETRIES = 2;
const CREDENTIAL_RETRY_DELAY_MS = 5_000;

/** Result of a single authorization probe. */
type ProbeOutcome =
	| "authorized"
	| "credential_error"
	| "transient_error"
	| "rate_limited";

interface SessionInfo {
	id: bigint;
	callback_url: string;
	telegram_user_id: string;
}

export class TelegramSessionWatchdog {
	private timer: ReturnType<typeof setInterval> | null = null;

	/** Whether a health-check tick is currently in progress. */
	private busy = false;

	private tickStartedAt = 0;

	private readonly serverPositions = new Map<string, number>();

	private readonly probeErrors = new Map<string, unknown>();

	private readonly rateLimitedUntil = new Map<string, number>();

	private readonly sessionsUnderConfirmation = new Set<string>();

	private readonly reconnectingSessions = new Map<string, { rowId: bigint; startedAt: number }>();

	private readonly failedReconnects = new Map<
		string,
		{ failedAttempts: number; firstFailedAt: number }
	>();

	private readonly lastReconnectStartedAt = new Map<string, number>();

	private readonly handedOverSessionIds = new Set<string>();

	private disconnectedSessionIds = new Set<string>();

	private readonly libraryReconnectFirstSeenAt = new Map<string, number>();

	private waitingReconnects: TelegramSessionRecord[] = [];

	private readonly stallTrackers = new Map<
		string,
		{ localPosition: number; stalledSince: number }
	>();

	/**
	 * Sessions reconnected because of a stall or lost catch-up replies, with the fresh
	 * client's first local pts (null until read). A client without a stored position starts
	 * at the server's pts, so being level proves nothing; only a pts above that first
	 * reading shows an update arrived.
	 */
	private readonly stallReconnectBaselines = new Map<string, number | null>();

	private readonly lastLoggedAt = new Map<string, number>();

	/**
	 * Tracks the current run of authorization-probe failures per session: the
	 * time it failed alone, how many checks failed, and when the last counted
	 * check ran (absent while the run is paused by a network outage).
	 */
	private readonly failureRuns = new Map<
		string,
		{
			failingMilliseconds: number;
			failedChecks: number;
			lastCountedAt: number | undefined;
			firstFailedAt: number;
		}
	>();

	/** Last lifecycle reason emitted per session, used to avoid callback spam. */
	private readonly lastEmittedReason = new Map<string, string>();

	/**
	 * Starts the watchdog timer.
	 * Safe to call multiple times — calling start on an already-running
	 * watchdog is a no-op.
	 */
	start(): void {
		if (this.timer) return;

		const intervalSec = Math.max(
			1,
			parseInt(process.env.WATCHDOG_INTERVAL_SECONDS ?? "60", 10),
		);

		TelegramClientService.sessionProblemListener = (sessionId, kind, error, requestName) => {
			void this.handleReportedProblem(sessionId, kind, error, requestName);
		};
		TelegramClientService.isReconnecting = (sessionId) => this.isReconnecting(sessionId);

		this.timer = setInterval(() => {
			this.tick().catch((error) => {
				console.error(
					`[Watchdog] Unhandled error during tick: ${TelegramUtils.loggableErrorMessage(error)}`,
				);
			});
		}, intervalSec * 1000);

		console.log(`[Watchdog] Started — interval: ${intervalSec}s`);
	}

	/** Stops the watchdog timer. */
	stop(): void {
		this.waitingReconnects = [];
		this.handedOverSessionIds.clear();
		if (this.timer) {
			clearInterval(this.timer);
			this.timer = null;
			TelegramClientService.sessionProblemListener = undefined;
			TelegramClientService.isReconnecting = () => false;
			console.log("[Watchdog] Stopped");
		}
	}

	// ── Private ──────────────────────────────────────────────────────────

	private async runOncePerSession(
		sessionId: string,
		work: () => Promise<void>,
	): Promise<void> {
		if (this.sessionsUnderConfirmation.has(sessionId)) return;

		this.sessionsUnderConfirmation.add(sessionId);
		try {
			await work();
		} finally {
			this.sessionsUnderConfirmation.delete(sessionId);
		}
	}

	private async confirmThenEnd(
		sessionId: string,
		client: TelegramClientService,
		trigger: string,
	): Promise<void> {
		const confirmed = await this.reprobeWithRetries(sessionId, client);
		if (confirmed === "credential_error") {
			await this.revokeUnauthorizedSession(sessionId, trigger);
			this.failureRuns.delete(sessionId);
			this.lastEmittedReason.delete(sessionId);
		} else if (confirmed === "authorized") {
			this.failureRuns.delete(sessionId);
			this.lastEmittedReason.delete(sessionId);
		}
		// transient_error and rate_limited → inconclusive; leave state for the next tick
	}

	private async handleReportedProblem(
		sessionId: string,
		kind: SessionProblemKind,
		error: unknown,
		requestName: string,
	): Promise<void> {
		const client = TelegramClientService.getFromPool(sessionId);
		if (!client) return;

		const trigger = SessionEndTrigger.invoke(requestName);
		try {
			await this.runOncePerSession(sessionId, async () => {
				if (kind === "catch_up_lost") {
					if (this.isReconnecting(sessionId)) return;
					// Already reconnected once and nothing arrived since: the stall check ends it.
					if (this.stallReconnectBaselines.has(sessionId)) return;
					this.stallReconnectBaselines.set(sessionId, null);
					console.warn(
						`[Watchdog] Session=${TelegramUtils.hashSession(sessionId).slice(0, 12)} lost ${LOST_CATCH_UP_REPLIES_BEFORE_REBUILD} catch-up replies in a row — rebuilding the connection`,
					);
					// The next tick's revive pass reconnects it with a fresh client and its back-off.
					await this.handOverToReconnect(sessionId, client);
					return;
				}
				if (kind === "frozen") {
					await TelegramClientService.invalidate(
						sessionId,
						SessionDisconnectReason.fromError(error, client.getClient().connected ?? false),
						{ trigger, error },
					);
					return;
				}
				await this.confirmThenEnd(sessionId, client, trigger);
			});
		} catch (handlingError) {
			console.error(
				`[Watchdog] Ending a reported ${kind} session failed session=${TelegramUtils.hashSession(sessionId).slice(0, 12)}: ${TelegramUtils.loggableErrorMessage(handlingError)}`,
			);
		}
	}

	/**
	 * Single watchdog tick.
	 * Guards against overlapping ticks if a previous one is still running.
	 */
	private async tick(): Promise<void> {
		if (this.busy) {
			const runningMs = Date.now() - this.tickStartedAt;
			if (runningMs >= TICK_OVERRUN_LOG_INTERVAL_MS) {
				this.logAtMostEvery(
					"tick-overrun",
					TICK_OVERRUN_LOG_INTERVAL_MS,
					"error",
					`[Watchdog] Tick still running after ${Math.round(runningMs / 1000)}s`,
				);
			}
			return;
		}

		this.busy = true;
		this.tickStartedAt = Date.now();
		this.serverPositions.clear();
		this.probeErrors.clear();
		try {
			await this.evictLoggedOutSessions();
			await this.disconnectStalledSessions();
			await this.reviveDeadSessions();
		} finally {
			this.busy = false;
		}
	}

	/**
	 * Performs a fresh MTProto round-trip to determine whether a session's
	 * auth key is still valid on this tick.
	 *
	 * We deliberately avoid gramjs `isUserAuthorized()`: it memoises its result,
	 * so once a session is observed as unauthorized it never re-checks. That
	 * left the watchdog permanently reporting stale "all sessions failed"
	 * even after the underlying connection recovered. A direct `updates.GetState`
	 * invoke reflects the live state every time.
	 *
	 * Errors are split into three classes: credential errors (401 /
	 * AUTH_KEY_DUPLICATED — a definitive verdict from Telegram, the network
	 * round-trip itself worked), rate limits (a flood wait, which is never a
	 * failure) and transient errors (timeouts, network) which are absorbed by
	 * the majority-failure circuit breaker in the caller.
	 */
	private async probeSession(
		sessionId: string,
		client: TelegramClientService,
	): Promise<ProbeOutcome> {
		try {
			const state = await TelegramUtils.withTimeout(
				client.getClient().invoke(new Api.updates.GetState()),
				PROBE_TIMEOUT_MS,
				"authorization probe timed out",
			);
			this.serverPositions.set(sessionId, state.pts);
			return "authorized";
		} catch (error) {
			const floodSeconds = TelegramUtils.floodWaitSeconds(error);
			if (floodSeconds !== null) {
				this.rateLimitedUntil.set(sessionId, Date.now() + floodSeconds * 1000);
				return "rate_limited";
			}
			this.probeErrors.set(sessionId, error);
			return TelegramUtils.isCredentialError(error)
				? "credential_error"
				: "transient_error";
		}
	}

	/**
	 * Re-probes a session that just returned a credential error, up to
	 * {@link CREDENTIAL_MAX_RETRIES} times at {@link CREDENTIAL_RETRY_DELAY_MS}
	 * intervals, returning early as soon as a probe comes back authorized.
	 * The returned outcome is the last probe's result.
	 */
	private async reprobeWithRetries(
		sessionId: string,
		client: TelegramClientService,
	): Promise<ProbeOutcome> {
		let outcome: ProbeOutcome = "credential_error";
		for (let retry = 1; retry <= CREDENTIAL_MAX_RETRIES; retry++) {
			await this.sleep(CREDENTIAL_RETRY_DELAY_MS);
			if (this.isRateLimited(sessionId)) return "rate_limited";
			outcome = await this.probeSession(sessionId, client);
			if (outcome === "authorized" || outcome === "rate_limited") break;
		}
		return outcome;
	}

	/** Resolves after `ms` milliseconds. */
	private sleep(ms: number): Promise<void> {
		return new Promise((resolve) => setTimeout(resolve, ms));
	}

	/**
	 * Scenario 1: Pool contains a session whose user has logged out.
	 *
	 * First probes every pooled session with `isUserAuthorized()`, then
	 * applies a circuit breaker: if most sessions failed in this tick
	 * the cause is almost certainly a network outage rather than
	 * individual logouts, so the failure runs of the failing sessions are
	 * paused (the outage counts toward neither time nor checks, what was
	 * counted before is kept), the run of a session that passed is cleared,
	 * and no sessions are evicted.
	 *
	 * Individual failures are tracked as a run of failed checks; a connected
	 * session is only handed over to the reconnect once the run has failed for
	 * {@link REVOKE_AFTER_FAILING_MS} and holds at least
	 * {@link REVOKE_AFTER_FAILED_CHECKS} checks where it alone (not the whole
	 * pool) fails. A session with a dead connection is left to the reconnect
	 * at once, and one that is neither connected nor dead (the library is
	 * reconnecting it) is handed over once it has been so for
	 * {@link LIBRARY_RECONNECT_GRACE_MS}, counted from the first tick that saw
	 * it so.
	 */
	private async evictLoggedOutSessions(): Promise<void> {
		const pooledIds = TelegramClientService.getPooledSessionIds();
		for (const sessionId of this.libraryReconnectFirstSeenAt.keys()) {
			if (!pooledIds.includes(sessionId)) this.libraryReconnectFirstSeenAt.delete(sessionId);
		}
		if (pooledIds.length === 0) return;

		for (const [sessionId, limitedUntil] of this.rateLimitedUntil) {
			if (Date.now() >= limitedUntil) this.rateLimitedUntil.delete(sessionId);
		}

		const results = new Map<string, ProbeOutcome>();

		// Probe all sessions concurrently. Each check is an MTProto round-trip,
		// so running 100+ sequentially would make a single tick take far longer
		// than the watchdog interval.
		await Promise.all(
			pooledIds.map(async (sessionId) => {
				const client = TelegramClientService.getFromPool(sessionId);
				if (!client) return;

				if (client.isConnectionDead()) {
					this.libraryReconnectFirstSeenAt.delete(sessionId);
					this.failureRuns.delete(sessionId);
					return;
				}

				if (!client.isConnected()) {
					if (this.reconnectingSessions.has(sessionId)) {
						this.libraryReconnectFirstSeenAt.delete(sessionId);
						return;
					}
					const firstSeenAt = this.libraryReconnectFirstSeenAt.get(sessionId) ?? this.tickStartedAt;
					this.libraryReconnectFirstSeenAt.set(sessionId, firstSeenAt);
					if (this.tickStartedAt - firstSeenAt >= LIBRARY_RECONNECT_GRACE_MS) {
						this.libraryReconnectFirstSeenAt.delete(sessionId);
						await this.handOverToReconnect(sessionId, client);
					}
					return;
				}

				this.libraryReconnectFirstSeenAt.delete(sessionId);

				if (this.isRateLimited(sessionId)) {
					this.pauseFailureRun(sessionId);
					return;
				}

				const outcome = await this.probeSession(sessionId, client);
				if (outcome === "rate_limited") {
					this.pauseFailureRun(sessionId);
					return;
				}
				results.set(sessionId, outcome);
			}),
		);

		// Credential errors are a definitive verdict from Telegram (the network
		// round-trip itself succeeded), so they are exempt from the
		// network-outage circuit breaker and the slow failure-run
		// tracking below. Confirm with a short bounded retry, then end the
		// session, which tells Chat-X. Without the confirmation a
		// mass logout would trip the breaker and loop forever.
		for (const [sessionId, outcome] of [...results]) {
			if (outcome !== "credential_error") continue;
			results.delete(sessionId);

			const client = TelegramClientService.getFromPool(sessionId);
			if (!client) continue;

			await this.runOncePerSession(sessionId, () =>
				this.confirmThenEnd(sessionId, client, SessionEndTrigger.PROBE),
			);
		}

		const total = results.size;
		const failedCount = [...results.values()].filter(
			(v) => v !== "authorized",
		).length;

		if (this.isMostlyFailing(failedCount, total)) {
			const allFailed = failedCount === total;
			this.logAtMostEvery(
				allFailed ? "all-sessions-failed" : "most-sessions-failed",
				REPEATED_LOG_INTERVAL_MS,
				"warn",
				allFailed
					? `[Watchdog] All ${total} sessions failed authorization — likely a network issue, skipping eviction`
					: `[Watchdog] ${failedCount}/${total} sessions failed — likely a network issue, skipping eviction`,
			);
			this.pauseFailureRuns(results);
			return;
		}

		for (const [sessionId, outcome] of results) {
			if (outcome === "authorized") {
				this.failureRuns.delete(sessionId);
				this.lastEmittedReason.delete(sessionId);
				continue;
			}

			const failureRun = this.countFailedCheck(sessionId, this.tickStartedAt);

			if (
				failureRun.failingMilliseconds >= REVOKE_AFTER_FAILING_MS &&
				failureRun.failedChecks >= REVOKE_AFTER_FAILED_CHECKS
			) {
				const client = TelegramClientService.getFromPool(sessionId);
				if (client) await this.handOverToReconnect(sessionId, client);
			} else {
				this.logAtMostEvery(
					`authorization-failed:${sessionId}`,
					REPEATED_LOG_INTERVAL_MS,
					"warn",
					`[Watchdog] Session authorization check failed (failed checks: ${failureRun.failedChecks}, failing for ${Math.round(failureRun.failingMilliseconds / 1000)}s)`,
				);
			}
		}
	}

	private isRateLimited(sessionId: string): boolean {
		const limitedUntil = this.rateLimitedUntil.get(sessionId);
		return limitedUntil !== undefined && Date.now() < limitedUntil;
	}

	private pauseFailureRun(sessionId: string): void {
		const failureRun = this.failureRuns.get(sessionId);
		if (failureRun) failureRun.lastCountedAt = undefined;
	}

	private pauseFailureRuns(results: Map<string, ProbeOutcome>): void {
		for (const [sessionId, outcome] of results) {
			const failureRun = this.failureRuns.get(sessionId);
			if (!failureRun) continue;
			if (outcome === "authorized") this.failureRuns.delete(sessionId);
			else failureRun.lastCountedAt = undefined;
		}
	}

	private async disconnectStalledSessions(): Promise<void> {
		const pooledIds = TelegramClientService.getPooledSessionIds();
		const now = Date.now();
		const confirmedStalls: {
			sessionId: string;
			localPosition: number;
			serverPosition: number;
			stalledForSeconds: number;
		}[] = [];

		for (const sessionId of this.stallTrackers.keys()) {
			if (!pooledIds.includes(sessionId)) this.stallTrackers.delete(sessionId);
		}

		for (const logKey of this.lastLoggedAt.keys()) {
			const separatorIndex = logKey.indexOf(":");
			if (
				separatorIndex !== -1 &&
				!pooledIds.includes(logKey.slice(separatorIndex + 1))
			) {
				this.lastLoggedAt.delete(logKey);
			}
		}

		let probeFailedCount = 0;
		for (const sessionId of pooledIds) {
			const serverPosition = this.serverPositions.get(sessionId);
			if (serverPosition === undefined) {
				this.stallTrackers.delete(sessionId);
				probeFailedCount++;
				continue;
			}

			const client = TelegramClientService.getFromPool(sessionId)?.getClient();
			const localPosition = client?.updateManager.state?.pts;
			if (localPosition !== undefined && this.stallReconnectBaselines.has(sessionId)) {
				const baseline = this.stallReconnectBaselines.get(sessionId);
				if (baseline === null) this.stallReconnectBaselines.set(sessionId, localPosition);
				else if (baseline !== undefined && localPosition > baseline) {
					this.stallReconnectBaselines.delete(sessionId);
				}
			}
			if (localPosition === undefined || serverPosition <= localPosition) {
				this.stallTrackers.delete(sessionId);
				continue;
			}

			const tracker = this.stallTrackers.get(sessionId);
			if (!tracker || tracker.localPosition !== localPosition) {
				this.stallTrackers.set(sessionId, {
					localPosition,
					stalledSince: now,
				});
				void client?.catchUp();
				const behindLogKey = `behind:${sessionId}`;
				if (this.isLogDue(behindLogKey, REPEATED_LOG_INTERVAL_MS)) {
					const behindInfo = await this.resolveSessionInfo(sessionId).catch(
							(error) => {
								console.warn(
									`[Watchdog] Session lookup for the catch-up log line failed: ${TelegramUtils.loggableErrorMessage(error)}`,
								);
								return null;
							},
						);
					if (behindInfo) {
						this.logAtMostEvery(
							behindLogKey,
							REPEATED_LOG_INTERVAL_MS,
							"warn",
							`[Watchdog] Session user=${behindInfo.telegram_user_id} is behind the server (local pts=${localPosition}, server pts=${serverPosition}) — requesting catch-up`,
						);
					}
				}
				continue;
			}

			if (now - tracker.stalledSince >= STALL_CONFIRM_MS) {
				confirmedStalls.push({
					sessionId,
					localPosition,
					serverPosition,
					stalledForSeconds: Math.round((now - tracker.stalledSince) / 1000),
				});
			}
		}

		const behindCount = this.stallTrackers.size + probeFailedCount;
		if (
			confirmedStalls.length > 0 &&
			pooledIds.length > 2 &&
			behindCount / pooledIds.length > 0.5
		) {
			this.logAtMostEvery(
				"stalled-majority",
				REPEATED_LOG_INTERVAL_MS,
				"warn",
				`[Watchdog] ${behindCount}/${pooledIds.length} sessions stopped receiving updates — likely a Telegram issue, skipping`,
			);
			return;
		}

		for (const stalled of confirmedStalls) {
			const info = await this.resolveSessionInfo(stalled.sessionId);
			if (!info) {
				this.logAtMostEvery(
					`stalled-without-record:${stalled.sessionId}`,
					REPEATED_LOG_INTERVAL_MS,
					"warn",
					"[Watchdog] Stalled session has no session record — cannot notify or revoke",
				);
				continue;
			}

			if (!this.stallReconnectBaselines.has(stalled.sessionId)) {
				this.stallReconnectBaselines.set(stalled.sessionId, null);
				this.stallTrackers.delete(stalled.sessionId);
				console.warn(
					`[Watchdog] Session user=${info.telegram_user_id} stopped receiving updates for ${stalled.stalledForSeconds}s (local pts=${stalled.localPosition}, server pts=${stalled.serverPosition}) — reconnecting once because of a stall`,
				);
				const client = TelegramClientService.getFromPool(stalled.sessionId);
				if (client) await this.handOverToReconnect(stalled.sessionId, client);
				continue;
			}

			this.logAtMostEvery(
				`stalled:${stalled.sessionId}`,
				REPEATED_LOG_INTERVAL_MS,
				"warn",
				`[Watchdog] Session user=${info.telegram_user_id} stopped receiving updates for ${stalled.stalledForSeconds}s (local pts=${stalled.localPosition}, server pts=${stalled.serverPosition}) — disconnecting`,
			);
			await TelegramClientService.invalidate(
				stalled.sessionId,
				SessionDisconnectReason.RECEIVING_UPDATES_STALLED,
				{ trigger: SessionEndTrigger.STALLED },
			);
			this.stallReconnectBaselines.delete(stalled.sessionId);
		}
	}

	private async revokeUnauthorizedSession(
		sessionId: string,
		trigger: string,
	): Promise<void> {
		const probeError = this.probeErrors.get(sessionId);
		const connected = TelegramClientService.getFromPool(sessionId)?.getClient().connected ?? false;
		await TelegramClientService.invalidate(
			sessionId,
			SessionDisconnectReason.fromError(probeError, connected),
			{ trigger, error: probeError },
		);
	}

	private async handOverToReconnect(
		sessionId: string,
		client: TelegramClientService,
	): Promise<void> {
		TelegramClientService.removeFromPool(sessionId, client);
		this.handedOverSessionIds.add(sessionId);
		this.failureRuns.delete(sessionId);
		await this.closeClient(sessionId, client);
	}

	private async closeClient(sessionId: string, client: TelegramClientService): Promise<void> {
		await client.destroy().catch((error) => {
			console.error(
				`[Watchdog] Closing the client of session=${TelegramUtils.hashSession(sessionId).slice(0, 12)} failed: ${TelegramUtils.loggableErrorMessage(error)}`,
			);
		});
	}

	private isReconnecting(sessionId: string): boolean {
		if (this.reconnectingSessions.has(sessionId) || this.failedReconnects.has(sessionId)) {
			return true;
		}
		// The hand-over mark and queue entry of an ended session stay until the next
		// revive pass; without this check the session would answer 503 until then.
		if (TelegramClientService.hasEnded(sessionId)) return false;
		// Handed-over sessions, and queued ones that are not pooled, have an active row but no
		// pooled client until their reconnect starts, so a request would open a second client.
		return (
			this.handedOverSessionIds.has(sessionId) ||
			this.waitingReconnects.some((session) => session.session_id === sessionId)
		);
	}

	private logAtMostEvery(
		key: string,
		intervalMs: number,
		level: "warn" | "error",
		message: string,
	): void {
		if (!this.isLogDue(key, intervalMs)) return;

		this.lastLoggedAt.set(key, Date.now());
		console[level](message);
	}

	private isLogDue(key: string, intervalMs: number): boolean {
		const lastLoggedAt = this.lastLoggedAt.get(key);
		return lastLoggedAt === undefined || Date.now() - lastLoggedAt >= intervalMs;
	}

	/**
	 * Scenario 3: Database has an active session that is not connected.
	 *
	 * Queries the database for the active and disconnecting sessions belonging
	 * to this server. Active ones that are missing from the pool or pooled with
	 * a dead connection are queued for a reconnect, the one that waited longest
	 * first, at most {@link MAX_CONCURRENT_RECONNECTS} at a time, not sooner
	 * after their last attempt started than {@link reconnectDelayMs} gives for
	 * their failed attempts so far (2 minutes growing to 30), and without the
	 * tick waiting for them. A session marked as reconnecting
	 * that is connected again is reported to Chat-X until Chat-X accepts; a
	 * disconnecting one only gets its end callback sent again until Chat-X
	 * accepts.
	 */
	private async reviveDeadSessions(): Promise<void> {
		const serverName = process.env.SERVER_NAME ?? "";
		if (!serverName) {
			this.handedOverSessionIds.clear();
			return;
		}

		for (const { rowId, startedAt } of this.reconnectingSessions.values()) {
			if (Date.now() - startedAt >= SLOW_RECONNECT_MS) {
				this.logAtMostEvery(
					`slow-reconnect-${rowId}`,
					REPEATED_LOG_INTERVAL_MS,
					"warn",
					`[Watchdog] Session id=${rowId} has been reconnecting for more than ${SLOW_RECONNECT_MS / 1000}s`,
				);
			}
		}

		let activeSessions: TelegramSessionRecord[];

		try {
			activeSessions = await DatabaseClient.getInstance().execute(
				(db) =>
					db
						.select({
							id: telegramSessions.id,
							session_id: telegramSessions.session_id,
							telegram_user_id: telegramSessions.telegram_user_id,
							callback_url: telegramSessions.callback_url,
							status: telegramSessions.status,
							disconnect_reason: telegramSessions.disconnect_reason,
						})
						.from(telegramSessions)
						.where(
							and(
								inArray(telegramSessions.status, [
									SessionStatus.ACTIVE,
									SessionStatus.DISCONNECTING,
								]),
								eq(telegramSessions.server_name, serverName),
							),
						),
			);
		} catch (error) {
			console.error("[Watchdog] Failed to query active sessions:", error);
			return;
		}

		const activeRows = activeSessions.filter(
			(session) => session.status === SessionStatus.ACTIVE,
		);
		const activeSessionIds = new Set(activeRows.map((session) => session.session_id));
		for (const sessionId of [...this.failedReconnects.keys()]) {
			if (!activeSessionIds.has(sessionId)) this.forgetReconnectFailures(sessionId);
		}
		for (const sessionId of this.lastReconnectStartedAt.keys()) {
			if (!activeSessionIds.has(sessionId)) this.lastReconnectStartedAt.delete(sessionId);
		}
		for (const sessionId of this.stallReconnectBaselines.keys()) {
			if (!activeSessionIds.has(sessionId)) this.stallReconnectBaselines.delete(sessionId);
		}

		const pooledSessionIds = new Set(TelegramClientService.getPooledSessionIds());
		const notConnected: TelegramSessionRecord[] = [];
		const connectedAgain: TelegramSessionRecord[] = [];
		const dueForReconnect: TelegramSessionRecord[] = [];
		for (const session of activeRows) {
			const pooledClient = pooledSessionIds.has(session.session_id)
				? TelegramClientService.getFromPool(session.session_id)
				: undefined;
			if (pooledClient?.isConnected()) {
				if (
					session.disconnect_reason &&
					session.callback_url &&
					!this.reconnectingSessions.has(session.session_id)
				) {
					connectedAgain.push(session);
				}
				continue;
			}

			notConnected.push(session);
			const lastStartedAt = this.lastReconnectStartedAt.get(session.session_id);
			if (
				(!pooledClient || pooledClient.isConnectionDead()) &&
				!this.reconnectingSessions.has(session.session_id) &&
				!this.isRateLimited(session.session_id) &&
				(lastStartedAt === undefined ||
					this.tickStartedAt - lastStartedAt >=
						reconnectDelayMs(this.failedReconnects.get(session.session_id)?.failedAttempts ?? 0))
			) {
				dueForReconnect.push(session);
			}
		}

		const previouslyDisconnectedSessionIds = this.disconnectedSessionIds;
		this.disconnectedSessionIds = new Set(notConnected.map((session) => session.session_id));
		for (const sessionId of this.handedOverSessionIds) {
			if (!this.disconnectedSessionIds.has(sessionId)) this.handedOverSessionIds.delete(sessionId);
		}

		this.waitingReconnects = dueForReconnect.sort(
			(first, second) =>
				(this.lastReconnectStartedAt.get(first.session_id) ?? 0) -
				(this.lastReconnectStartedAt.get(second.session_id) ?? 0),
		);
		this.startWaitingReconnects();

		const notices = [
			...activeSessions
				.filter((session) => session.status === SessionStatus.DISCONNECTING)
				.map((session) => ({
					kind: "end notice",
					session,
					sent: TelegramClientService.notifySessionEnded(
						session.session_id,
						session.callback_url,
						session.telegram_user_id,
						session.disconnect_reason as string,
					),
				})),
			...connectedAgain.map((session) => ({
				kind: "reconnected notice",
				session,
				sent: this.notifyReconnected(session),
			})),
			...notConnected
				.filter(
					(session) =>
						previouslyDisconnectedSessionIds.has(session.session_id) &&
						!this.reconnectingSessions.has(session.session_id),
				)
				.map((session) => ({
					kind: "reconnecting notice",
					session,
					sent: this.notifyReconnectFailed(session, SessionDisconnectReason.RECONNECT_FAILED),
				})),
		];
		const outcomes = await Promise.allSettled(notices.map((notice) => notice.sent));
		outcomes.forEach((outcome, index) => {
			if (outcome.status === "rejected") {
				console.error(
					`[Watchdog] Sending the ${notices[index].kind} failed for session id=${notices[index].session.id}: ${TelegramUtils.loggableErrorMessage(outcome.reason)}`,
				);
			}
		});
	}

	private startWaitingReconnects(): void {
		while (
			this.reconnectingSessions.size < MAX_CONCURRENT_RECONNECTS &&
			this.waitingReconnects.length > 0
		) {
			const session = this.waitingReconnects.shift()!;

			this.reconnectSession(session)
				.catch((error) => {
					console.error(
						`[Watchdog] Reconnect of session id=${session.id} crashed: ${TelegramUtils.loggableErrorMessage(error)}`,
					);
				})
				.finally(() => {
					this.startWaitingReconnects();
				});
		}
	}

	private async reconnectSession(session: TelegramSessionRecord): Promise<void> {
		const sessionId = session.session_id;
		this.reconnectingSessions.set(sessionId, { rowId: session.id, startedAt: Date.now() });
		this.lastReconnectStartedAt.set(sessionId, this.tickStartedAt);

		try {
			console.log(
				`[Watchdog] Session id=${session.id} is active in DB but not connected — Reconnecting`,
			);

			if (
				session.callback_url &&
				!this.lastEmittedReason.has(sessionId) &&
				!this.stallReconnectBaselines.has(sessionId)
			) {
				await SessionCallbackService.notify(
					session.callback_url,
					"telegram_session_disconnected",
					sessionId,
					session.telegram_user_id,
					"reconnecting",
					SessionDisconnectReason.RECONNECTING,
				);
				this.lastEmittedReason.set(sessionId, SessionDisconnectReason.RECONNECTING);
			}

			const pooledClient = TelegramClientService.getFromPool(sessionId);
			let connected = false;
			try {
				const client = pooledClient ?? TelegramClientService.create(sessionId);
				try {
					await this.connectWithCredentialRetry(client);
				} catch (connectError) {
					if (!pooledClient) {
						await this.closeClient(sessionId, client);
					} else if (
						connectError instanceof Error &&
						connectError.message === RECONNECT_TIMEOUT_MESSAGE
					) {
						await this.handOverToReconnect(sessionId, client);
					}
					throw connectError;
				}
				if (await this.stopWhenEndedWhileReconnecting(session, client, pooledClient)) return;
				connected = true;

				let probeOutcome = await this.probeSession(sessionId, client);
				if (probeOutcome === "credential_error") {
					probeOutcome = await this.reprobeWithRetries(sessionId, client);
				}
				if (probeOutcome === "credential_error" || probeOutcome === "transient_error") {
					const probeError = this.probeErrors.get(sessionId);
					await this.handOverToReconnect(sessionId, client);
					throw probeError;
				}

				if (await this.stopWhenEndedWhileReconnecting(session, client, pooledClient)) return;

				if (!pooledClient) {
					TelegramClientService.addToPool(sessionId, client, session.telegram_user_id);
				}
				this.lastEmittedReason.delete(sessionId);
				this.lastReconnectStartedAt.delete(sessionId);
				this.forgetReconnectFailures(sessionId);
				console.log(
					`[Watchdog] Session id=${session.id} reconnect successfully`,
				);
			} catch (error) {
				console.error(
					`[Watchdog] Failed to reconnect session id=${session.id}: ${TelegramUtils.loggableErrorMessage(error)}`,
				);

				// A credential error, from the connect after its bounded retries or
				// from the probe, means the session is dead for good. End it: its
				// row leaves ACTIVE first, so the revive loop stops picking it up,
				// and Chat-X is told.
				if (TelegramUtils.isCredentialError(error)) {
					await TelegramClientService.invalidate(
						sessionId,
						SessionDisconnectReason.fromError(error, connected),
						{ trigger: SessionEndTrigger.RECONNECT, error },
					);
					this.lastEmittedReason.delete(sessionId);
					this.forgetReconnectFailures(sessionId);
					return;
				}

				const reason = SessionDisconnectReason.fromError(error, connected);
				const failedReconnect = this.failedReconnects.get(sessionId) ?? {
					failedAttempts: 0,
					firstFailedAt: Date.now(),
				};
				this.failedReconnects.set(sessionId, failedReconnect);
				const floodSeconds = TelegramUtils.floodWaitSeconds(error);
				if (floodSeconds !== null) {
					this.rateLimitedUntil.set(sessionId, Date.now() + floodSeconds * 1000);
				} else if (
					await this.endWhenReconnectKeepsFailing(session, error, reason, failedReconnect)
				) {
					return;
				}

				await this.notifyReconnectFailed(session, reason);
			}
		} finally {
			this.reconnectingSessions.delete(sessionId);
			this.handedOverSessionIds.delete(sessionId);
		}
	}

	private async stopWhenEndedWhileReconnecting(
		session: TelegramSessionRecord,
		client: TelegramClientService,
		pooledClient: TelegramClientService | undefined,
	): Promise<boolean> {
		if (!TelegramClientService.hasEnded(session.session_id)) return false;

		console.log(`[Watchdog] Session id=${session.id} ended while reconnecting`);
		if (!pooledClient) await this.closeClient(session.session_id, client);
		return true;
	}

	private async notifyReconnectFailed(
		session: TelegramSessionRecord,
		reason: string,
	): Promise<void> {
		if (
			!session.callback_url ||
			this.lastEmittedReason.get(session.session_id) === SessionDisconnectReason.RECONNECT_FAILED
		) {
			return;
		}

		if (!session.disconnect_reason) {
			await DatabaseClient.getInstance().execute((db) =>
				db
					.update(telegramSessions)
					.set({ disconnect_reason: reason })
					.where(
						and(
							eq(telegramSessions.session_id, session.session_id),
							eq(telegramSessions.server_name, process.env.SERVER_NAME ?? ""),
							eq(telegramSessions.status, SessionStatus.ACTIVE),
							isNull(telegramSessions.disconnect_reason),
						),
					),
			);
		}

		const accepted = await SessionCallbackService.notify(
			session.callback_url,
			"telegram_session_disconnected",
			session.session_id,
			session.telegram_user_id,
			"disconnected",
			SessionDisconnectReason.RECONNECT_FAILED,
		);
		if (accepted) {
			this.lastEmittedReason.set(session.session_id, SessionDisconnectReason.RECONNECT_FAILED);
		}
	}

	private async notifyReconnected(session: TelegramSessionRecord): Promise<void> {
		const accepted = await SessionCallbackService.notify(
			session.callback_url,
			"telegram_session_reconnected",
			session.session_id,
			session.telegram_user_id,
			"reconnected",
			SessionDisconnectReason.RECONNECTED,
		);
		if (!accepted) return;

		await DatabaseClient.getInstance().execute((db) =>
			db
				.update(telegramSessions)
				.set({ disconnect_reason: null })
				.where(
					and(
						eq(telegramSessions.session_id, session.session_id),
						eq(telegramSessions.server_name, process.env.SERVER_NAME ?? ""),
						eq(telegramSessions.status, SessionStatus.ACTIVE),
					),
				),
		);
		this.lastEmittedReason.delete(session.session_id);
	}

	private isMostlyFailing(failedCount: number, total: number): boolean {
		return (failedCount === total && total > 1) || (total > 2 && failedCount / total > 0.5);
	}

	private countFailedCheck(sessionId: string, countedAt: number) {
		const failureRun = this.failureRuns.get(sessionId) ?? {
			failingMilliseconds: 0,
			failedChecks: 0,
			lastCountedAt: undefined,
			firstFailedAt: countedAt,
		};
		if (failureRun.lastCountedAt !== undefined) {
			failureRun.failingMilliseconds += countedAt - failureRun.lastCountedAt;
		}
		failureRun.lastCountedAt = countedAt;
		failureRun.failedChecks++;
		this.failureRuns.set(sessionId, failureRun);
		return failureRun;
	}

	private forgetReconnectFailures(sessionId: string): void {
		this.failedReconnects.delete(sessionId);
		this.failureRuns.delete(sessionId);
	}

	private async endWhenReconnectKeepsFailing(
		session: TelegramSessionRecord,
		error: unknown,
		reason: string,
		failedReconnect: { failedAttempts: number; firstFailedAt: number },
	): Promise<boolean> {
		failedReconnect.failedAttempts++;

		if (Date.now() - failedReconnect.firstFailedAt < RECONNECT_GIVE_UP_AFTER_MS) {
			return false;
		}

		await TelegramClientService.invalidate(
			session.session_id,
			reason,
			{
				trigger: SessionEndTrigger.RECONNECT,
				failingSince: new Date(failedReconnect.firstFailedAt).toISOString(),
				error,
			},
		);
		this.lastEmittedReason.delete(session.session_id);
		this.forgetReconnectFailures(session.session_id);
		return true;
	}

	/**
	 * Connects a session, retrying credential errors up to
	 * {@link CREDENTIAL_MAX_RETRIES} times at {@link CREDENTIAL_RETRY_DELAY_MS}
	 * intervals. Every connect of the given client is limited to
	 * {@link RECONNECT_ATTEMPT_DEADLINE_MS}. Non-credential errors (network,
	 * timeouts) are thrown immediately — the caller counts them as one failed
	 * reconnect attempt. If the retries are exhausted the last credential error
	 * is thrown, which the caller treats as terminal.
	 */
	private async connectWithCredentialRetry(client: TelegramClientService): Promise<void> {
		for (let attempt = 0; ; attempt++) {
			try {
				await TelegramUtils.withTimeout(
					client.connect(),
					RECONNECT_ATTEMPT_DEADLINE_MS,
					RECONNECT_TIMEOUT_MESSAGE,
				);
				return;
			} catch (error) {
				if (
					!TelegramUtils.isCredentialError(error) ||
					attempt >= CREDENTIAL_MAX_RETRIES
				) {
					throw error;
				}
				console.warn(
					`[Watchdog] Credential error on reconnect — retry ${attempt + 1}/${CREDENTIAL_MAX_RETRIES} in ${CREDENTIAL_RETRY_DELAY_MS / 1000}s`,
				);
				await this.sleep(CREDENTIAL_RETRY_DELAY_MS);
			}
		}
	}

	private async resolveSessionInfo(
		sessionId: string,
	): Promise<SessionInfo | null> {
		const rows = await DatabaseClient.getInstance().execute((db) =>
			db
				.select({
					id: telegramSessions.id,
					callback_url: telegramSessions.callback_url,
					telegram_user_id: telegramSessions.telegram_user_id,
				})
				.from(telegramSessions)
				.where(
					and(
						eq(telegramSessions.session_id, sessionId),
						eq(
							telegramSessions.server_name,
							process.env.SERVER_NAME ?? "",
						),
						eq(telegramSessions.status, SessionStatus.ACTIVE),
					),
				)
				.limit(1),
		);
		return rows[0] ?? null;
	}
}
