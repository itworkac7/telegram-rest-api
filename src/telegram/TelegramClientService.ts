import { Api, TelegramClient } from "teleproto";
import { StringSession } from "teleproto/sessions";
import { LogLevel } from "teleproto/extensions/Logger";
import { eq, and } from "drizzle-orm";
import { EventHandler, type SentMessageContext } from "./EventHandler";
import { DatabaseClient } from "../database/DatabaseClient";
import { SessionStatus } from "../database/constants/SessionStatus";
import { TelegramClientInterface } from "./interface/Telegram";
import { SessionCallbackService } from "../services/SessionCallbackService";
import { SessionDisconnectReason } from "./SessionDisconnectReason";
import { messages, telegramSessions, tenantMessageState } from "../database/schema";
import { TelegramUtils, type SessionProblemKind } from "./TelegramUtils";
import { TelegramLogger } from "./TelegramLogger";
import { UpdatePositionStore, type UpdateManagerInternals } from "./UpdatePositionStore";

const LOGOUT_DEADLINE_MS = 10_000;

export interface SessionEndDetails {
	trigger: string;
	failingSince?: string;
	error?: unknown;
}

interface TelegramSessionRecord {
	id: bigint;
	session_id: string;
	telegram_user_id: string;
	telegram_username: string;
	status: string;
}

/**
 * Manages individual Telegram client connections and a static pool
 * of live authenticated sessions.
 *
 * Each instance wraps a single TelegramClient.
 * The static pool keeps authenticated clients alive for real-time use
 * (sending/receiving messages). On startup, active sessions are restored
 * from the database via {@link restoreFromDatabase}.
 */
export class TelegramClientService implements TelegramClientInterface {
	// ── Static Pool State ──────────────────────────────────────────────

	private static readonly pool = new Map<string, TelegramClientService>();
	private static readonly eventHandlers = new Map<string, EventHandler>();
	private static readonly endedSessionIds = new Set<string>();

	static sessionProblemListener:
		| ((
				sessionId: string,
				kind: SessionProblemKind,
				error: unknown,
				requestName: string,
		  ) => void)
		| undefined;

	static isReconnecting: (sessionId: string) => boolean = () => false;

	// ── Instance State ─────────────────────────────────────────────────

	private readonly client: TelegramClient;
	private readonly logger = new TelegramLogger(() =>
		this.telegramUserId ? `user=${this.telegramUserId}` : "",
	);
	private telegramUserId: string | undefined;

	private constructor(
		private readonly apiId: number,
		private readonly apiHash: string,
		private readonly sessionId: string,
	) {
		this.client = new TelegramClient(
			new StringSession(this.sessionId),
			this.apiId,
			this.apiHash,
			{
				// Keep the transport-level connect loop short: the watchdog owns
				// the retry cadence (it reconnects sessions that are not connected
				// with growing delays and caps credential retries), so a failed
				// connect should surface quickly instead of blocking a tick for
				// 10 × 2s.
				connectionRetries: 2,
				retryDelay: 5000,
				maxConcurrentDownloads: 4,
				baseLogger: this.logger,
			},
		);

		// gramjs logs every connect / disconnect / reconnect step at info/warn.
		// When a session gets stuck reconnecting (e.g. a contested auth key),
		// this produced ~100k log lines per minute that were buffered on the
		// heap and contributed to OOM. Restrict gramjs to errors only; the
		// logger still lets flood-wait sleeps through (see TelegramLogger).
		this.client.setLogLevel(LogLevel.ERROR);
	}

	static create(sessionId: string): TelegramClientService {
		const apiId = parseInt(process.env.TELEGRAM_API_ID ?? "", 10);
		const apiHash = process.env.TELEGRAM_API_HASH ?? "";

		if (!apiId || !apiHash) {
			throw new Error(
				"TELEGRAM_API_ID and TELEGRAM_API_HASH must be set in environment variables",
			);
		}

		return new TelegramClientService(apiId, apiHash, sessionId);
	}

	/**
	 * Returns a connected client for the given session.
	 * If the session is already pooled the existing instance is returned;
	 * otherwise a fresh connection is created (caller owns its lifecycle).
	 */
	static async initialize(
		sessionId: string = "",
	): Promise<TelegramClientService> {
		if (sessionId !== "" && TelegramClientService.pool.has(sessionId)) {
			return TelegramClientService.pool.get(sessionId) as TelegramClientService;
		}

		const client = TelegramClientService.create(sessionId);
		try {
			await client.connect();
		} catch (error) {
			// A failed connect (e.g. AUTH_KEY_DUPLICATED thrown on the initial
			// InvokeWithLayer) still leaves gramjs's auto-reconnect machinery
			// running in the background. If the client isn't torn down it becomes
			// an orphaned instance that reconnects forever — leaking TCP sockets
			// and heap until the process OOM-crashes. Destroy it before
			// surfacing the error so callers (restore/revive/withTelegramSession)
			// can fail without leaking.
			await client.destroy().catch(() => {});
			throw error;
		}
		return client;
	}

	/**
	 * Registers an authenticated client in the pool and starts
	 * its incoming-message handler.
	 */
	static addToPool(
		sessionId: string,
		client: TelegramClientService,
		telegramUserId?: string,
	): void {
		TelegramClientService.pool.set(sessionId, client);

		if (telegramUserId) {
			client.telegramUserId = telegramUserId;
			TelegramClientService.startEventHandler(sessionId, client, telegramUserId);
		}
	}

	static hasEnded(sessionId: string): boolean {
		return TelegramClientService.endedSessionIds.has(sessionId);
	}

	static removeFromPool(sessionId: string, client: TelegramClientService): boolean {
		if (TelegramClientService.pool.get(sessionId) !== client) return false;

		TelegramClientService.stopEventHandler(sessionId);
		TelegramClientService.pool.delete(sessionId);
		return true;
	}

	/** Names a session in logs without its session string, which is the auth key. */
	static telegramUserIdOf(sessionId: string): string | undefined {
		return TelegramClientService.pool.get(sessionId)?.telegramUserId;
	}

	/** Checks whether a session is currently held in the pool. */
	static isPooled(sessionId: string): boolean {
		return TelegramClientService.pool.has(sessionId);
	}

	/** Returns the IDs of all sessions currently held in the pool. */
	static getPooledSessionIds(): string[] {
		return [...TelegramClientService.pool.keys()];
	}

	/** Returns the pooled client instance for a session, or undefined. */
	static getFromPool(sessionId: string): TelegramClientService | undefined {
		return TelegramClientService.pool.get(sessionId);
	}

	static async findSessionRecord(sessionId: string) {
		const sessionRows = await DatabaseClient.getInstance().execute((database) =>
			database
				.select({
					callback_url: telegramSessions.callback_url,
					telegram_user_id: telegramSessions.telegram_user_id,
				})
				.from(telegramSessions)
				.where(
					and(
						eq(telegramSessions.session_id, sessionId),
						eq(telegramSessions.server_name, process.env.SERVER_NAME ?? ""),
						eq(telegramSessions.status, SessionStatus.ACTIVE),
					),
				)
				.limit(1),
		);
		return sessionRows[0] ?? null;
	}

	/**
	 * Ends an active session: marks its row `disconnecting` with the reason,
	 * takes it out of the pool, tells Chat-X once, then logs out from Telegram
	 * (only when it was pooled, and Chat-X accepted the notice or the reason is
	 * `logout`), closes the client and deletes its queued messages. The row is
	 * kept and becomes `disconnected` when Chat-X accepts the callback; until
	 * then the watchdog sends the callback again.
	 *
	 * Returns `false` if no active session matches on this server, so callers
	 * can distinguish between a valid end and an invalid/foreign/ended session.
	 */
	static async invalidate(
		sessionId: string,
		reason: string,
		endDetails: SessionEndDetails,
	): Promise<boolean> {
		TelegramClientService.stopEventHandler(sessionId);

		const db = DatabaseClient.getInstance();

		const endedRows = await db.execute((database) =>
			database
				.update(telegramSessions)
				.set({
					status: SessionStatus.DISCONNECTING,
					disconnect_reason: reason,
				})
				.where(
					and(
						eq(telegramSessions.session_id, sessionId),
						eq(telegramSessions.server_name, process.env.SERVER_NAME ?? ""),
						eq(telegramSessions.status, SessionStatus.ACTIVE),
					),
				)
				.returning({
					id: telegramSessions.id,
					telegram_user_id: telegramSessions.telegram_user_id,
					callback_url: telegramSessions.callback_url,
				}),
		);
		const endedRow = endedRows[0];
		if (!endedRow) {
			return false;
		}
		TelegramClientService.endedSessionIds.add(sessionId);

		console.log(
			`[Session] Session id=${endedRow.id} user=${endedRow.telegram_user_id} disconnected reason=${reason} trigger=${endDetails.trigger} failingSince=${endDetails.failingSince ?? "none"} error=${endDetails.error === undefined ? "none" : TelegramUtils.loggableErrorMessage(endDetails.error)}`,
		);

		const pooledClient = TelegramClientService.pool.get(sessionId);
		if (pooledClient) TelegramClientService.removeFromPool(sessionId, pooledClient);

		let accepted = false;
		try {
			accepted = await TelegramClientService.notifySessionEnded(
				sessionId,
				endedRow.callback_url,
				endedRow.telegram_user_id,
				reason,
			);
		} catch (noticeError) {
			console.error(
				`[Session] Sending the end notice failed for session id=${endedRow.id}: ${TelegramUtils.loggableErrorMessage(noticeError)}`,
			);
		}

		if (pooledClient) {
			if (accepted || reason === SessionDisconnectReason.LOGOUT) {
				try {
					await TelegramUtils.withTimeout(
						pooledClient.getClient().invoke(new Api.auth.LogOut()),
						LOGOUT_DEADLINE_MS,
						"logout timed out",
					);
				} catch (error) {
					console.warn(
						`[Session] Logout not confirmed for user ${endedRow.telegram_user_id}: ${error instanceof Error ? error.message : error}`,
					);
				}
			} else {
				console.warn(
					`[Session] Logout skipped for user ${endedRow.telegram_user_id}: Chat-X did not accept the end notice`,
				);
			}
			pooledClient.destroy().catch((error) => {
				console.error(
					`[Session] Closing client failed for user ${endedRow.telegram_user_id}: ${error instanceof Error ? error.message : error}`,
				);
			});
		}

		await db.execute((database) =>
			database.delete(messages).where(eq(messages.session_id, endedRow.id)),
		);
		await db.execute((database) =>
			database
				.delete(tenantMessageState)
				.where(eq(tenantMessageState.session_id, endedRow.id)),
		);

		return true;
	}

	static async notifySessionEnded(
		sessionId: string,
		callbackUrl: string,
		telegramUserId: string,
		reason: string,
	): Promise<boolean> {
		const userLoggedOut = reason === SessionDisconnectReason.LOGOUT;
		const accepted = callbackUrl
			? await SessionCallbackService.notify(
					callbackUrl,
					userLoggedOut ? "telegram_session_removed" : "telegram_session_disconnected",
					sessionId,
					telegramUserId,
					userLoggedOut ? "removed" : "disconnected",
					reason,
				)
			: true;

		if (accepted) {
			await DatabaseClient.getInstance().execute((database) =>
				database
					.update(telegramSessions)
					.set({
						status: SessionStatus.DISCONNECTED,
						session_id: TelegramUtils.hashSession(sessionId),
					})
					.where(
						and(
							eq(telegramSessions.session_id, sessionId),
							eq(telegramSessions.server_name, process.env.SERVER_NAME ?? ""),
							eq(telegramSessions.status, SessionStatus.DISCONNECTING),
						),
					),
			);
		}

		return accepted;
	}

	/**
	 * Restores all active sessions for this server from the database,
	 * reconnects each, and registers them in the pool.
	 */
	static async restoreFromDatabase(): Promise<void> {
		const serverName = process.env.SERVER_NAME ?? "";
		if (!serverName) {
			console.log("No telegram sessions to restore");
			return;
		}

		const db = DatabaseClient.getInstance();
		const sessions = await db.execute((d) =>
			d
				.select()
				.from(telegramSessions)
				.where(
					and(
						eq(telegramSessions.status, SessionStatus.ACTIVE),
						eq(telegramSessions.server_name, serverName),
					),
				),
		);

		for (const session of sessions) {
			try {
				const client = await TelegramClientService.initialize(
					session.session_id,
				);
				TelegramClientService.addToPool(
					session.session_id,
					client,
					session.telegram_user_id,
				);
			} catch (error) {
				console.error(`Failed to restore session id=${session.id}:`, error);
			}
		}

		console.log(
			`Session restore complete: ${TelegramClientService.pool.size}/${sessions.length} restored`,
		);
	}

	static async drainAll(): Promise<void> {
		await Promise.all(
			[...TelegramClientService.eventHandlers.values()].map((handler) => handler.drain()),
		);
	}

	// ── Static: Private Helpers ────────────────────────────────────────

	private static startEventHandler(
		sessionId: string,
		client: TelegramClientService,
		telegramUserId: string,
	): void {
		TelegramClientService.stopEventHandler(sessionId);

		const handler = new EventHandler(
			client.getClient(),
			telegramUserId,
			sessionId,
			(kind, error, requestName) =>
				TelegramClientService.sessionProblemListener?.(sessionId, kind, error, requestName),
		);
		TelegramClientService.eventHandlers.set(sessionId, handler);

		handler.start().catch((error) => {
			console.error(
				`Failed to start event handler for user ${telegramUserId}:`,
				error,
			);
		});
	}

	private static stopEventHandler(sessionId: string): void {
		const handler = TelegramClientService.eventHandlers.get(sessionId);
		if (handler) {
			handler.stop();
			TelegramClientService.eventHandlers.delete(sessionId);
		}
	}

	// ── Instance Methods ───────────────────────────────────────────────

	async connect(): Promise<void> {
		const updateManager = this.client.updateManager as unknown as UpdateManagerInternals;
		// A client holding no position asks Telegram for the current one on connect and skips the gap since the last client.
		if (!updateManager.state) {
			const position = await UpdatePositionStore.load(this.sessionId);
			if (position) UpdatePositionStore.seed(updateManager, position);
		}
		await this.client.connect();
	}

	async destroy(): Promise<void> {
		await this.client.destroy();
	}

	getClient(): TelegramClient {
		return this.client;
	}

	isConnectionDead(): boolean {
		return this.client._sender?.lifecycle === "dead";
	}

	isConnected(): boolean {
		return this.client.connected === true;
	}

	/**
	 * Captures and persists a message this session just sent (via SendMessage /
	 * SendMedia / SendMultiMedia) by routing the RPC response through the
	 * session's event handler. No-op when the session has no active handler
	 * (e.g. a transient, non-pooled client) — such sessions don't forward.
	 */
	async captureSentResult(
		result: unknown,
		context: SentMessageContext,
	): Promise<void> {
		const handler = TelegramClientService.eventHandlers.get(this.sessionId);
		if (handler) {
			await handler.captureSentResult(result, context);
		}
	}

	getSession(): string {
		return (this.client.session as StringSession).save();
	}
}
