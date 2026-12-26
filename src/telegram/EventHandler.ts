import { Api, TelegramClient } from "teleproto";
import { Raw } from "teleproto/events";
import { UpdateConnectionState } from "teleproto/network";
import bigInt from "big-integer";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { eq, and } from "drizzle-orm";
import { DatabaseClient } from "../database/DatabaseClient";
import { DeliveryDispatcher } from "../services/DeliveryDispatcher";
import { S3UploadService } from "../services/S3UploadService";
import {
	TelegramUtils,
	LOST_CATCH_UP_REPLIES_BEFORE_REBUILD,
	type SessionProblemKind,
} from "./TelegramUtils";
import { telegramSessions, messages, type UpdatePosition } from "../database/schema";
import { UpdatePositionStore, type UpdateManagerInternals } from "./UpdatePositionStore";

const INIT_DELAY_MS = 5000;
const CATCH_UP_DEADLINE_MS = 120_000;
// Must stay above the 60s rate limit wait that the library sleeps through before it retries a call.
const READ_PARTICIPANTS_DEADLINE_MS = 120_000;
const DIALOG_RELOAD_INTERVAL_MS = 10 * 60_000;
const LOST_REPLY_LOG_INTERVAL_MS = 10 * 60_000;
const DIALOG_LIMIT = 100;

type ChannelResolver = (
	channelId: string,
	tracker: unknown,
) => Promise<Api.InputChannel | undefined>;

const AUTO_DOWNLOAD_MEDIA = !["false", "0", "no", "off"].includes(
	(process.env.AUTO_DOWNLOAD_IMAGE_WHEN_RECEIVE ?? "true")
		.trim()
		.toLowerCase(),
);

function patchPayloadWithMedia(
	parsed: Record<string, unknown>,
	mediaList: ParsedMedia[],
	urls: string[],
): void {
	const chatPhoto = mediaList.find((m) => m.fileType === "chat_photo");
	if (chatPhoto) {
		parsed.image_link = urls[mediaList.indexOf(chatPhoto)];
	}

	const regular = mediaList.filter((m) => m.fileType !== "chat_photo");
	if (regular.length > 0) {
		parsed.attachments = regular.map((m) => ({
			file_unique_id: m.fileUniqueId,
			file_type: m.fileType,
			url: urls[mediaList.indexOf(m)],
		}));
	}

	parsed.download_failed = false;
	parsed.media_downloaded = true;
}

interface ParsedMedia {
	fileUniqueId: string;
	fileType: string;
	rawInputJson: string;
}

interface RawInputPhoto {
	type: "photo";
	id: string;
	accessHash: string;
	fileReference: string;
	thumbSize: string;
	/** Set when the photo has only inline sizes; getFile cannot serve those. */
	inlineJpegBase64?: string;
	dcId: number;
	messageId: number;
	peerId: string;
	peerType: "user" | "chat" | "channel";
}

interface RawInputChatPhoto {
	type: "chat_photo";
	photoId: string;
	peerId: string;
	peerType: "chat" | "channel" | "user";
	dcId: number;
}

interface RawInputDocument {
	type: "document";
	id: string;
	accessHash: string;
	fileReference: string;
	dcId: number;
	messageId: number;
	peerId: string;
	peerType: "user" | "chat" | "channel";
	mimeType: string;
	ext: string;
}

type RawInput = RawInputPhoto | RawInputChatPhoto | RawInputDocument;

/**
 * The minimal request context needed to reconstruct a sent message when
 * Telegram replies with a compact `UpdateShortSentMessage` (which omits the
 * peer and body).
 */
export interface SentMessageContext {
	peer: unknown;
	message?: string;
	entities?: Api.TypeMessageEntity[];
	replyToMessageId?: number;
	deletedIds?: number[];
}

export class EventHandler {
	private readonly client: TelegramClient;
	private readonly telegramUserId: string;
	private readonly sessionId: string;
	private readonly sessionHash: string;

	private rawHandler: ((update: Api.TypeUpdate) => void) | null = null;
	private originalInvoke: TelegramClient["invoke"] | null = null;
	private originalResolveChannel: ChannelResolver | null = null;
	private dialogReload: Promise<boolean> | null = null;
	private readonly dialogReloadStartedAt = new Map<string, number>();
	private readonly lostReplyLoggedAt = new Map<string, number>();
	private readonly unresolvedGroupLoggedAt = new Map<string, number>();
	private readonly persisting = new Set<Promise<void>>();
	private saving: Promise<void> | null = null;
	private saveAgain = false;
	private stopped = false;
	private consecutiveLostCatchUps = 0;

	constructor(
		client: TelegramClient,
		telegramUserId: string,
		sessionId: string,
		private readonly reportSessionProblem: (
			kind: SessionProblemKind,
			error: unknown,
			requestName: string,
		) => void,
	) {
		this.client = client;
		this.telegramUserId = telegramUserId;
		this.sessionId = sessionId;
		this.sessionHash = TelegramUtils.hashSession(sessionId);
	}

	async start(): Promise<void> {
		this.rawHandler = (update: Api.TypeUpdate) => {
			this.handleRawUpdate(update);
		};

		this.client.addEventHandler(this.rawHandler, new Raw({}));
		this.limitCatchUpDuration();
		this.reloadDialogsForUnknownSupergroup();

		// Updates the client applied between its connect and this handler went to no handler; fetch them again.
		const position = await UpdatePositionStore.load(this.sessionId);
		if (position) {
			const updateManager = this.updateManager();
			UpdatePositionStore.seed(updateManager, position);
			updateManager.recentMessageKeys.clear();
			updateManager.recentMessageQueue.length = 0;
			await this.client.catchUp();
			// catchUp fetches only the global difference; a supergroup's gap would wait for its next update.
			for (const channelId of Object.keys(position.channels)) {
				void updateManager.fetchChannelDifference(channelId);
			}
		}

		await this.delay(INIT_DELAY_MS);

		try {
			const dialogs = await this.client.getDialogs({ limit: DIALOG_LIMIT });
			this.trackSupergroups(dialogs);
		} catch {
			// Non-fatal — events still work if update state is already present
		}

		console.log(`[EventHandler] Started for user ${this.telegramUserId}`);
	}

	stop(): void {
		this.stopped = true;
		if (this.rawHandler) {
			this.client.removeEventHandler(this.rawHandler, new Raw({}));
			this.rawHandler = null;
		}
		if (this.originalInvoke) {
			this.client.invoke = this.originalInvoke;
			this.originalInvoke = null;
		}
		if (this.originalResolveChannel) {
			(
				this.client.updateManager as unknown as { resolveChannel: ChannelResolver }
			).resolveChannel = this.originalResolveChannel;
			this.originalResolveChannel = null;
		}
	}

	/** Stops taking updates and saves the position once the updates already taken are stored. */
	async drain(): Promise<void> {
		this.stopped = true;
		await this.saving;
		if (this.rawHandler) {
			this.client.removeEventHandler(this.rawHandler, new Raw({}));
			this.rawHandler = null;
		}
		await this.saveNow();
	}

	private updateManager(): UpdateManagerInternals {
		return this.client.updateManager as unknown as UpdateManagerInternals;
	}

	// A supergroup without a tracker would start at its next update's pts and lose the gap before it.
	private trackSupergroups(dialogs: Awaited<ReturnType<TelegramClient["getDialogs"]>>): void {
		const updateManager = this.updateManager();
		for (const dialog of dialogs) {
			if (
				!(dialog.entity instanceof Api.Channel) ||
				!(dialog.dialog instanceof Api.Dialog) ||
				dialog.dialog.pts === undefined
			) {
				continue;
			}
			const tracker = updateManager.getOrCreateChannel(dialog.entity.id.toString());
			if (!tracker.pts.inited()) tracker.pts.init(dialog.dialog.pts);
		}
	}

	private track(persist: Promise<void>): Promise<void> {
		this.persisting.add(persist);
		const settled = () => this.scheduleSave();
		persist.then(settled, settled);
		return persist;
	}

	private scheduleSave(): void {
		if (this.stopped) return;
		if (this.saving) {
			this.saveAgain = true;
			return;
		}
		this.saving = this.saveNow().finally(() => {
			this.saving = null;
			if (this.saveAgain) {
				this.saveAgain = false;
				this.scheduleSave();
			}
		});
	}

	private async saveNow(): Promise<void> {
		const updateManager = this.updateManager();
		const state = updateManager.state;
		const position: UpdatePosition | null = state
			? { pts: state.pts, qts: state.qts, date: state.date, seq: state.seq, channels: {} }
			: null;
		for (const [channelId, tracker] of updateManager.channels) {
			if (position && tracker.pts.inited()) position.channels[channelId] = tracker.pts.current();
		}

		// The library moves its position before it hands the update to this handler.
		await new Promise((resolve) => setImmediate(resolve));
		const persists = [...this.persisting];
		const results = await Promise.allSettled(persists);
		for (const persist of persists) this.persisting.delete(persist);
		if (!position || results.some((result) => result.status === "rejected")) return;

		try {
			await UpdatePositionStore.save(this.sessionId, position);
		} catch (error) {
			console.warn(
				`[EventHandler] Saving the update position failed for user ${this.telegramUserId}: ${error instanceof Error ? error.message : error}`,
			);
		}
	}

	private reportGap(): void {
		this.track(this.storeGap()).catch((error) =>
			console.error("[EventHandler] Error storing an update gap:", error),
		);
	}

	private async storeGap(): Promise<void> {
		const sessionRecord = await this.resolveSessionRecord();
		if (sessionRecord === null) return;

		await DatabaseClient.getInstance().execute((d) =>
			d.insert(messages).values({
				session_id: sessionRecord.id,
				raw_payload: JSON.stringify({
					event: "telegram_updates_too_long",
					sessionHash: this.sessionHash,
					receiverId: { userId: sessionRecord.telegram_user_id, className: "PeerUser" },
				}),
				status: "downloaded",
				updated_at: new Date(),
			}),
		);
		DeliveryDispatcher.wake(sessionRecord.id);
	}

	private reloadDialogsForUnknownSupergroup(): void {
		const updateManager = this.client.updateManager as unknown as {
			resolveChannel: ChannelResolver;
		};
		const originalResolveChannel = updateManager.resolveChannel;
		this.originalResolveChannel = originalResolveChannel;
		updateManager.resolveChannel = async (channelId, tracker) => {
			const inputChannel = await originalResolveChannel.call(
				updateManager,
				channelId,
				tracker,
			);
			if (inputChannel) return inputChannel;

			const groupId = String(channelId);
			const startedAt = this.dialogReloadStartedAt.get(groupId);
			if (
				startedAt !== undefined &&
				Date.now() - startedAt < DIALOG_RELOAD_INTERVAL_MS
			) {
				return undefined;
			}

			if (!this.dialogReload) {
				this.dialogReloadStartedAt.set(groupId, Date.now());
				this.dialogReload = this.reloadDialogs().finally(() => {
					this.dialogReload = null;
				});
			}
			if (!(await this.dialogReload)) return undefined;

			const reloadedChannel = await originalResolveChannel.call(
				updateManager,
				channelId,
				tracker,
			);
			const lastLoggedAt = this.unresolvedGroupLoggedAt.get(groupId);
			if (
				!reloadedChannel &&
				(lastLoggedAt === undefined ||
					Date.now() - lastLoggedAt >= DIALOG_RELOAD_INTERVAL_MS)
			) {
				this.unresolvedGroupLoggedAt.set(groupId, Date.now());
				console.warn(
					`[EventHandler] Supergroup ${groupId} not resolvable for user ${this.telegramUserId} — updates of this group are skipped`,
				);
			}
			return reloadedChannel;
		};
	}

	private async reloadDialogs(): Promise<boolean> {
		try {
			await TelegramUtils.withTimeout(
				this.client.getDialogs({ limit: DIALOG_LIMIT }),
				CATCH_UP_DEADLINE_MS,
				"dialog reload timed out",
			);
			return true;
		} catch (error) {
			console.warn(
				`[EventHandler] Dialog reload failed for user ${this.telegramUserId}: ${error instanceof Error ? error.message : error}`,
			);
			return false;
		}
	}

	private reportInvokeError(request: Api.AnyRequest, error: unknown): void {
		const floodSeconds = TelegramUtils.floodWaitSeconds(error);
		if (floodSeconds !== null) {
			console.warn(
				`[EventHandler] Rate limited user=${this.telegramUserId} request=${request.className} seconds=${floodSeconds}`,
			);
			return;
		}

		if (
			(request instanceof Api.updates.GetDifference ||
				request instanceof Api.updates.GetChannelDifference) &&
			TelegramUtils.telegramErrorCode(error) === "PERSISTENT_TIMESTAMP_INVALID"
		) {
			this.reportGap();
		}

		if (request instanceof Api.updates.GetState) return;

		const kind = TelegramUtils.classifySessionError(error);
		if (!kind) return;

		try {
			this.reportSessionProblem(kind, error, request.className);
		} catch (reportError) {
			console.warn(
				`[EventHandler] Reporting a session problem failed for user ${this.telegramUserId}: ${reportError instanceof Error ? reportError.message : reportError}`,
			);
		}
	}

	private limitCatchUpDuration(): void {
		const originalInvoke = this.client.invoke;
		this.originalInvoke = originalInvoke;
		this.client.invoke = ((request: Api.AnyRequest, dcId?: number) => {
			const reply = originalInvoke.call(this.client, request, dcId);
			if (dcId === undefined) {
				reply.catch((error: unknown) => this.reportInvokeError(request, error));
			}
			if (
				!(
					request instanceof Api.updates.GetDifference ||
					request instanceof Api.updates.GetChannelDifference
				)
			) {
				return reply;
			}
			return new Promise((resolve, reject) => {
				let lost = false;
				const timer = setTimeout(() => {
					lost = true;
					const lastLoggedAt = this.lostReplyLoggedAt.get(request.className);
					if (
						lastLoggedAt === undefined ||
						Date.now() - lastLoggedAt >= LOST_REPLY_LOG_INTERVAL_MS
					) {
						this.lostReplyLoggedAt.set(request.className, Date.now());
						console.warn(
							`[EventHandler] Catch-up reply lost for user ${this.telegramUserId} after ${CATCH_UP_DEADLINE_MS}ms — retrying`,
						);
					}
					reject(new Error("Catch-up reply lost"));
					this.countLostCatchUp(request);
				}, CATCH_UP_DEADLINE_MS);
				reply
					.then((result) => {
						if (!lost) this.consecutiveLostCatchUps = 0;
						if (
							result instanceof Api.updates.DifferenceTooLong ||
							result instanceof Api.updates.ChannelDifferenceTooLong
						) {
							this.reportGap();
						}
						resolve(result);
					}, reject)
					.finally(() => clearTimeout(timer));
			});
		}) as TelegramClient["invoke"];
	}

	private countLostCatchUp(request: Api.AnyRequest): void {
		this.consecutiveLostCatchUps += 1;
		if (this.consecutiveLostCatchUps < LOST_CATCH_UP_REPLIES_BEFORE_REBUILD) return;

		const count = this.consecutiveLostCatchUps;
		this.consecutiveLostCatchUps = 0;
		try {
			this.reportSessionProblem(
				"catch_up_lost",
				new Error(`Catch-up reply lost ${count} times in a row`),
				request.className,
			);
		} catch (reportError) {
			console.warn(
				`[EventHandler] Reporting a session problem failed for user ${this.telegramUserId}: ${reportError instanceof Error ? reportError.message : reportError}`,
			);
		}
	}

	/**
	 * Persists messages this session sent itself via the API (SendMessage /
	 * SendMedia / SendMultiMedia).
	 *
	 * GramJS returns the result of a send as the RPC response and never routes
	 * it through the realtime update stream this handler listens on, so without
	 * this the session's own outgoing messages are never stored or forwarded.
	 *
	 * Telegram replies in one of two shapes:
	 *   - `Updates` / `UpdatesCombined` — carries the full message (media, the
	 *     self/saved-messages chat, supergroups). We pull the message updates
	 *     straight out and persist them like any realtime update.
	 *   - `UpdateShortSentMessage` — a compact ack with only id/date/out and no
	 *     peer or body (the usual reply for private chats and basic groups). We
	 *     rebuild the `Message` from the original request the same way GramJS's
	 *     own `client.sendMessage()` does, tagging `fromId` with the session
	 *     user so downstream sender attribution is correct.
	 */
	async captureSentResult(
		result: unknown,
		context: SentMessageContext,
	): Promise<void> {
		for (const update of this.buildSentUpdates(result, context)) {
			await this.track(this.persistUpdate(update)).catch((err) =>
				console.error(
					"[EventHandler] Error persisting sent message:",
					err instanceof Error ? err.message : err,
				),
			);
		}
	}

	private buildSentUpdates(
		result: unknown,
		context: SentMessageContext,
	): Api.TypeUpdate[] {
		if (
			result instanceof Api.Updates ||
			result instanceof Api.UpdatesCombined
		) {
			return result.updates.filter(
				(u) =>
					u instanceof Api.UpdateNewMessage ||
					u instanceof Api.UpdateNewChannelMessage ||
					u instanceof Api.UpdateEditMessage ||
					u instanceof Api.UpdateEditChannelMessage ||
					u instanceof Api.UpdateChannel,
			);
		}

		if (result instanceof Api.messages.AffectedMessages && context.deletedIds) {
			const deleted = { messages: context.deletedIds, pts: result.pts, ptsCount: result.ptsCount };
			return [
				context.peer instanceof Api.InputChannel
					? new Api.UpdateDeleteChannelMessages({ channelId: context.peer.channelId, ...deleted })
					: new Api.UpdateDeleteMessages(deleted),
			];
		}

		if (result instanceof Api.UpdateShortSentMessage) {
			const peerId = this.inputPeerToPeer(context.peer);
			if (!peerId) return [];

			const message = new Api.Message({
				id: result.id,
				peerId,
				fromId: new Api.PeerUser({ userId: bigInt(this.telegramUserId) }),
				message: context.message ?? "",
				date: result.date,
				out: result.out,
				media: result.media ?? undefined,
				entities: result.entities ?? context.entities,
				replyTo: context.replyToMessageId
					? new Api.MessageReplyHeader({ replyToMsgId: context.replyToMessageId })
					: undefined,
				ttlPeriod: result.ttlPeriod ?? undefined,
			});

			return [
				new Api.UpdateNewMessage({
					message,
					pts: result.pts,
					ptsCount: result.ptsCount,
				}),
			];
		}

		return [];
	}

	private inputPeerToPeer(peer: unknown): Api.TypePeer | null {
		if (peer instanceof Api.InputPeerUser) {
			return new Api.PeerUser({ userId: peer.userId });
		}
		if (peer instanceof Api.InputPeerChat) {
			return new Api.PeerChat({ chatId: peer.chatId });
		}
		if (peer instanceof Api.InputPeerChannel) {
			return new Api.PeerChannel({ channelId: peer.channelId });
		}
		if (peer instanceof Api.InputPeerSelf) {
			return new Api.PeerUser({ userId: bigInt(this.telegramUserId) });
		}
		return null;
	}

	private handleRawUpdate(update: Api.TypeUpdate): void {
		if (
			update instanceof Api.UpdateUserTyping ||
			update instanceof Api.UpdateChatUserTyping ||
			update instanceof UpdateConnectionState ||
			update instanceof Api.UpdateUserStatus
		) {
			return;
		}

		// A channel gap inside a getDifference answer reaches the handlers without the library fetching it.
		if (update instanceof Api.UpdateChannelTooLong) {
			const channelId = update.channelId.toString();
			const updateManager = this.updateManager();
			if (updateManager.channels.get(channelId)?.pts.inited()) {
				void updateManager.fetchChannelDifference(channelId);
			}
		}

		this.track(this.persistUpdate(update)).catch((err) =>
			console.error("[EventHandler] Error persisting update:", err),
		);
	}

	private async persistUpdate(update: Api.TypeUpdate): Promise<void> {
		const sessionRecord = await this.resolveSessionRecord();
		if (sessionRecord === null) return;

		const isOutgoing = this.isOutgoingMessage(update);
		// Outgoing messages download every media type; incoming updates stay
		// restricted to photos (other media is fetched on demand later).
		const mediaList = this.extractMediaFromUpdate(update, isOutgoing);
		const hasMedia = this.messageHasMedia(update);
		const payload = this.extractSerializablePayload(update);
		const serialized = this.serializeBigInt(payload);
		const parsed = JSON.parse(serialized) as Record<string, unknown>;
		parsed.receiverId = {
			userId: sessionRecord.telegram_user_id,
			className: "PeerUser",
		};
		// The session string is the MTProto auth key, so only its hash leaves the
		// gateway; the consumer routes by matching sha256(channels.token).
		parsed.sessionHash = this.sessionHash;
		parsed.isOutgoingMessage = isOutgoing;
		parsed.has_media = hasMedia;
		parsed.media_downloaded = false;

		const readParticipants = await this.resolveReadParticipants(update);
		if (readParticipants !== null) {
			parsed.readParticipants = readParticipants;
		}

		if (mediaList.length > 0 && AUTO_DOWNLOAD_MEDIA) {
			const urls = await this.downloadMediaInline(mediaList);
			const allResolved = urls.every((u) => u !== null);

			if (allResolved) {
				patchPayloadWithMedia(parsed, mediaList, urls as string[]);
			} else {
				parsed.download_failed = true;
			}
		}

		const rawPayload = JSON.stringify(parsed);
		const db = DatabaseClient.getInstance();
		await db.execute((d) =>
			d.insert(messages).values({
				session_id: sessionRecord.id,
				raw_payload: rawPayload,
				status: "downloaded",
				updated_at: new Date(),
			}),
		);

		DeliveryDispatcher.wake(sessionRecord.id);
	}

	// ── Inline Download ─────────────────────────────────────────────────

	private async downloadMediaInline(
		mediaList: ParsedMedia[],
	): Promise<(string | null)[]> {
		return Promise.all(
			mediaList.map(async (media) => {
				const rawInput: RawInput = JSON.parse(media.rawInputJson);
				try {
					const buffer = await this.downloadFile(rawInput);
					if (!buffer || buffer.length === 0) return null;
					return await this.uploadFile(
						buffer,
						media.fileUniqueId,
						rawInput,
					);
				} catch (err) {
					const sizeNote =
						rawInput.type === "photo" ? ` (thumbSize ${rawInput.thumbSize})` : "";
					console.error(
						`[EventHandler] Inline download failed for ${media.fileUniqueId}${sizeNote}:`,
						err instanceof Error ? err.message : err,
					);
					return null;
				}
			}),
		);
	}

	private async downloadFile(rawInput: RawInput): Promise<Buffer> {
		if (rawInput.type === "chat_photo") {
			const peer = await this.resolveInputPeer(rawInput);
			const location = new Api.InputPeerPhotoFileLocation({
				peer,
				photoId: bigInt(rawInput.photoId),
				big: true,
			});
			const result = await this.client.downloadFile(location, {
				dcId: rawInput.dcId,
			});
			return this.toBuffer(result);
		}

		if (rawInput.type === "document") {
			const location = new Api.InputDocumentFileLocation({
				id: bigInt(rawInput.id),
				accessHash: bigInt(rawInput.accessHash),
				fileReference: Buffer.from(rawInput.fileReference, "base64"),
				thumbSize: "",
			});
			const result = await this.client.downloadFile(location, {
				dcId: rawInput.dcId,
			});
			return this.toBuffer(result);
		}

		if (rawInput.inlineJpegBase64) {
			return Buffer.from(rawInput.inlineJpegBase64, "base64");
		}

		const location = new Api.InputPhotoFileLocation({
			id: bigInt(rawInput.id),
			accessHash: bigInt(rawInput.accessHash),
			fileReference: Buffer.from(rawInput.fileReference, "base64"),
			thumbSize: rawInput.thumbSize,
		});
		const result = await this.client.downloadFile(location, {
			dcId: rawInput.dcId,
		});
		return this.toBuffer(result);
	}

	private async uploadFile(
		buffer: Buffer,
		fileUniqueId: string,
		rawInput: RawInput,
	): Promise<string> {
		const messageId = "messageId" in rawInput ? rawInput.messageId : 0;
		const subPath = rawInput.peerId;
		const isDocument = rawInput.type === "document";
		const fileName = isDocument
			? `${messageId}_${fileUniqueId}.${rawInput.ext}`
			: `${messageId}_${fileUniqueId}.jpg`;
		const contentType = isDocument
			? rawInput.mimeType || undefined
			: "image/jpeg";

		const tmpPath = path.join(os.tmpdir(), `tg_upload_${fileName}`);
		fs.writeFileSync(tmpPath, buffer);
		try {
			return await S3UploadService.upload(
				buffer,
				fileName,
				contentType,
				subPath,
			);
		} finally {
			fs.unlink(tmpPath, () => {});
		}
	}

	private async resolveInputPeer(
		rawInput: RawInputChatPhoto,
	): Promise<Api.TypeInputPeer> {
		if (rawInput.peerType === "chat") {
			return new Api.InputPeerChat({ chatId: bigInt(rawInput.peerId) });
		}
		const peer =
			rawInput.peerType === "channel"
				? new Api.PeerChannel({ channelId: bigInt(rawInput.peerId) })
				: new Api.PeerUser({ userId: bigInt(rawInput.peerId) });
		return (await this.client.getInputEntity(peer)) as Api.TypeInputPeer;
	}

	private toBuffer(result: string | Buffer | undefined): Buffer {
		if (Buffer.isBuffer(result)) return result;
		if (typeof result === "string") return Buffer.from(result, "binary");
		if (result === undefined) return Buffer.alloc(0);
		return Buffer.from(result as unknown as ArrayBuffer);
	}

	// ── Serializable Payload ────────────────────────────────────────────

	/**
	 * Raw updates that carry a `.message` hold circular refs back to the
	 * TelegramClient. Extract just the message for those; other update
	 * types (deletes, reactions, etc.) are safe to serialize directly.
	 */
	private extractSerializablePayload(update: Api.TypeUpdate): unknown {
		if (
			(update instanceof Api.UpdateNewMessage ||
				update instanceof Api.UpdateNewChannelMessage ||
				update instanceof Api.UpdateEditMessage ||
				update instanceof Api.UpdateEditChannelMessage) &&
			update.message
		) {
			return update.message;
		}
		return update;
	}

	private extractMediaFromUpdate(
		update: Api.TypeUpdate,
		downloadAllMedia: boolean,
	): ParsedMedia[] {
		const message = this.extractMessageFromUpdate(update);
		if (!message) return [];

		if (message instanceof Api.MessageService) {
			const { action } = message;
			if (
				action instanceof Api.MessageActionChatEditPhoto &&
				action.photo instanceof Api.Photo
			) {
				return [this.extractChatPhoto(action.photo, message)];
			}
			return [];
		}

		if (message instanceof Api.Message) {
			const media = this.extractMedia(message, downloadAllMedia);
			return media ? [media] : [];
		}

		return [];
	}

	private extractMessageFromUpdate(
		update: Api.TypeUpdate,
	): Api.Message | Api.MessageService | null {
		if (
			(update instanceof Api.UpdateNewMessage ||
				update instanceof Api.UpdateNewChannelMessage ||
				update instanceof Api.UpdateEditMessage ||
				update instanceof Api.UpdateEditChannelMessage) &&
			(update.message instanceof Api.Message ||
				update.message instanceof Api.MessageService)
		) {
			return update.message;
		}
		return null;
	}

	// ── Outgoing Detection ──────────────────────────────────────────────

	private isOutgoingMessage(update: Api.TypeUpdate): boolean {
		const message = this.extractMessageFromUpdate(update);
		if (!message) return false;
		return "out" in message && message.out === true;
	}

	/**
	 * Returns true if the message in the update carries any media
	 * (photo, document, video, audio, or chat photo action).
	 */
	private messageHasMedia(update: Api.TypeUpdate): boolean {
		const message = this.extractMessageFromUpdate(update);
		if (!message) return false;

		if (message instanceof Api.MessageService) {
			return (
				message.action instanceof Api.MessageActionChatEditPhoto &&
				message.action.photo instanceof Api.Photo
			);
		}

		if (message instanceof Api.Message && message.media) {
			if (
				message.media instanceof Api.MessageMediaPhoto &&
				message.media.photo instanceof Api.Photo
			) {
				return true;
			}
			if (
				message.media instanceof Api.MessageMediaDocument &&
				message.media.document instanceof Api.Document
			) {
				return true;
			}
		}

		return false;
	}

	// ── Media Extraction ────────────────────────────────────────────────

	/**
	 * Extracts media for automatic download.
	 *
	 * Photos are always extracted. When `downloadAllMedia` is true (e.g. for
	 * the session's own outgoing messages), documents (files, videos, audio)
	 * are extracted too. Otherwise non-photo media is left for the
	 * /messages/DownloadAttachments endpoint to fetch on demand.
	 */
	private extractMedia(
		msg: Api.Message,
		downloadAllMedia: boolean,
	): ParsedMedia | null {
		const { media } = msg;
		if (!media) return null;

		if (
			media instanceof Api.MessageMediaPhoto &&
			media.photo instanceof Api.Photo
		) {
			const { peerId, peerType } = this.extractPeerInfo(msg.peerId);
			const { photo } = media;
			const size = TelegramUtils.pickPhotoSize(photo);
			if (!size) return null;

			return {
				fileUniqueId: `photo_${photo.id.toString()}`,
				fileType: "photo",
				rawInputJson: JSON.stringify({
					type: "photo",
					id: photo.id.toString(),
					accessHash: photo.accessHash.toString(),
					fileReference: Buffer.from(photo.fileReference).toString("base64"),
					thumbSize: size.type,
					inlineJpegBase64:
						size.kind === "inline" ? size.jpeg.toString("base64") : undefined,
					dcId: photo.dcId,
					messageId: msg.id,
					peerId,
					peerType,
				}),
			};
		}

		if (
			downloadAllMedia &&
			media instanceof Api.MessageMediaDocument &&
			media.document instanceof Api.Document
		) {
			const { peerId, peerType } = this.extractPeerInfo(msg.peerId);
			const { document } = media;
			const mimeType = document.mimeType ?? "";

			return {
				fileUniqueId: `doc_${document.id.toString()}`,
				fileType: TelegramUtils.classifyDocType(document),
				rawInputJson: JSON.stringify({
					type: "document",
					id: document.id.toString(),
					accessHash: document.accessHash.toString(),
					fileReference: Buffer.from(document.fileReference).toString(
						"base64",
					),
					dcId: document.dcId,
					messageId: msg.id,
					peerId,
					peerType,
					mimeType,
					ext: TelegramUtils.inferDocExtension(document),
				}),
			};
		}

		return null;
	}

	private extractChatPhoto(
		photo: Api.Photo,
		message: Api.MessageService,
	): ParsedMedia {
		const { peerId, peerType } = this.extractPeerInfo(message.peerId);

		return {
			fileUniqueId: `photo_${photo.id.toString()}`,
			fileType: "chat_photo",
			rawInputJson: JSON.stringify({
				type: "chat_photo",
				photoId: photo.id.toString(),
				peerId,
				peerType,
				dcId: photo.dcId,
			}),
		};
	}

	/**
	 * Gets who read our message in a group, since a group read receipt does not
	 * say who read it. Returns `null` when it is not a group read receipt or the
	 * list cannot be fetched.
	 */
	private async resolveReadParticipants(
		update: Api.TypeUpdate,
	): Promise<{ userId: string; date: number }[] | null> {
		const isHistoryOutbox = update instanceof Api.UpdateReadHistoryOutbox;
		const isChannelOutbox = update instanceof Api.UpdateReadChannelOutbox;
		const isDiscussionOutbox =
			update instanceof Api.UpdateReadChannelDiscussionOutbox;
		if (!isHistoryOutbox && !isChannelOutbox && !isDiscussionOutbox) return null;

		const msgId = isDiscussionOutbox ? update.readMaxId : update.maxId;
		if (!msgId) return null;

		let peer: Api.TypeInputPeer;
		if (isChannelOutbox || isDiscussionOutbox) {
			const entity = await this.client
				.getEntity(update.channelId)
				.catch(() => null);
			if (!(entity instanceof Api.Channel) || !entity.accessHash) return null;
			peer = new Api.InputPeerChannel({
				channelId: entity.id,
				accessHash: entity.accessHash,
			});
		} else {
			if (update.peer instanceof Api.PeerUser) return null;
			if (!(update.peer instanceof Api.PeerChat)) return null;
			peer = new Api.InputPeerChat({ chatId: update.peer.chatId });
		}

		try {
			// Saving the update position waits for this store, so a lost reply must not hold it forever.
			const result = await TelegramUtils.withTimeout(
				this.client.invoke(
					new Api.messages.GetMessageReadParticipants({ peer, msgId }),
				),
				READ_PARTICIPANTS_DEADLINE_MS,
				"read participants timed out",
			);
			return result.map((participant) => ({
				userId: participant.userId.toString(),
				date: participant.date,
			}));
		} catch {
			return null;
		}
	}

	private extractPeerInfo(peer: Api.TypePeer): {
		peerId: string;
		peerType: "user" | "chat" | "channel";
	} {
		if (peer instanceof Api.PeerChannel) {
			return { peerId: peer.channelId.toString(), peerType: "channel" };
		}
		if (peer instanceof Api.PeerChat) {
			return { peerId: peer.chatId.toString(), peerType: "chat" };
		}
		return {
			peerId: (peer as Api.PeerUser).userId.toString(),
			peerType: "user",
		};
	}

	// ── Helpers ──────────────────────────────────────────────────────────

	private serializeBigInt(value: unknown): string {
		const seen = new WeakSet();
		return JSON.stringify(value, (k, v) => {
			if (k === "_client") return undefined;
			if (typeof v === "bigint") return v.toString();
			if (typeof v === "object" && v !== null) {
				if (seen.has(v)) return undefined;
				seen.add(v);
			}
			return v;
		});
	}

	private async resolveSessionRecord(): Promise<{
		id: bigint;
		telegram_user_id: string;
	} | null> {
		const db = DatabaseClient.getInstance();
		const rows = await db.execute((d) =>
			d
				.select({
					id: telegramSessions.id,
					telegram_user_id: telegramSessions.telegram_user_id,
				})
				.from(telegramSessions)
				.where(
					and(
						eq(telegramSessions.session_id, this.sessionId),
						eq(telegramSessions.status, "active"),
					),
				)
				.limit(1),
		);
		return rows[0] ?? null;
	}

	private delay(ms: number): Promise<void> {
		return new Promise((resolve) => setTimeout(resolve, ms));
	}
}
