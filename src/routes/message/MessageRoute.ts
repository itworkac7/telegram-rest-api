import { Api, TelegramClient, utils } from "teleproto";
import bigInt from "big-integer";
import { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { BaseRoute } from "../BaseRoute";
import { SuccessResponse, ErrorResponse } from "../../http/ApiResponse";
import {
	DownloadControl,
	FileTooLargeError,
	FloodWaitDownloadError,
	abortedError,
	asFloodError,
	downloadSettings,
	floodWaitBehindTimeout,
	floodWaitToReport,
	logSafe,
	logText,
	schedulerFloodWaitSeconds,
	sessionRedactor,
	sessionTag,
} from "../../telegram/DownloadControl";
import {
	DownloadJobRegistry,
	DownloadJobView,
	DownloadSlot,
} from "../../services/DownloadJobRegistry";
import {
	TelegramUtils,
	MediaType,
	RawMessageEntity,
} from "../../telegram/TelegramUtils";
import { S3UploadService, UploadSink } from "../../services/S3UploadService";
import { TelegramClientService } from "../../telegram/TelegramClientService";
import { SendTrace, sendDeadlineMs } from "../../telegram/SendTrace";

/** DocumentAttributeAudio.duration is an int32; teleproto throws on anything larger. */
const MAX_VOICE_DURATION = 2147483647;

interface MediaEntry {
	url: string;
	type: MediaType;
	duration?: number;
}

interface S3Attachment {
	file_unique_id: string;
	file_type: string;
	url: string;
}

interface DownloadContext {
	control: DownloadControl;
	/** sessionTag() of the session; the session string itself is never logged. */
	session: string;
	/** Peer as written to logs. GetMessages stores files under the session string, which must not be logged. */
	logPeer: string;
	/** sessionRedactor() of the session, applied to every error text that is logged. */
	redact: (text: string) => string;
	/** Background jobs queue here for a per-session download slot; the sync routes do not queue. */
	downloadSlot?: DownloadSlot;
	/** GetMessages still answers its message list, so an oversized document is skipped there instead of failing. */
	skipOversized?: boolean;
}

type FileResult = {
	attachments: S3Attachment[];
	outcome: "done" | "exists" | "skipped";
	/** Why a file was skipped, appended to its log line. */
	reason?: string;
};

async function downloadAndUploadToS3(
	client: TelegramClient,
	msg: Api.Message,
	peerId: string,
	context: DownloadContext,
): Promise<S3Attachment[]> {
	const { media } = msg;
	if (!media) return [];

	const subPath = `${peerId}`;
	const { control } = context;

	if (
		media instanceof Api.MessageMediaPhoto &&
		media.photo instanceof Api.Photo
	) {
		const { photo } = media;
		const fileUniqueId = `photo_${photo.id.toString()}`;
		const fileName = `${msg.id}_${fileUniqueId}.jpg`;

		return withFileLog(context, msg.id, fileUniqueId, undefined, async (onBytes) => {
			const existing = await existingOnS3(control, fileName, subPath, fileUniqueId, "photo");
			if (existing) return existing;

			const size = TelegramUtils.pickPhotoSize(photo);
			if (!size) return { outcome: "skipped", attachments: [] };

			const store = async (buffer: Buffer): Promise<FileResult> => {
				if (buffer.length === 0) return { outcome: "skipped", attachments: [] };
				const url = await uploadGuarded(control, buffer, fileName, "image/jpeg", subPath);
				return stored("done", fileUniqueId, "photo", url);
			};

			if (size.kind === "inline") return withSessionSlot(context, () => store(size.jpeg));

			const location = new Api.InputPhotoFileLocation({
				id: photo.id,
				accessHash: photo.accessHash,
				fileReference: photo.fileReference,
				thumbSize: size.type,
			});
			throwIfFlooded(client, photo.dcId);
			return withSessionSlot(context, async () => {
				let buffer: Buffer;
				try {
					buffer = await downloadGuarded(client, location, photo.dcId, control, onBytes);
				} catch (err) {
					// Prefixed, not wrapped: ErrorResponse reads `code` / `errorMessage`
					// off the original Telegram error.
					if (
						err instanceof Error &&
						!control.signal.aborted &&
						!(err instanceof FloodWaitDownloadError)
					) {
						err.message = `photo ${photo.id} thumbSize ${size.type}: ${err.message}`;
					}
					throw err;
				}
				return store(buffer);
			});
		});
	}

	if (
		media instanceof Api.MessageMediaDocument &&
		media.document instanceof Api.Document
	) {
		const doc = media.document;
		const fileType = TelegramUtils.classifyDocType(doc);

		const fileUniqueId = `doc_${doc.id.toString()}`;
		const ext = TelegramUtils.inferDocExtension(doc);
		const fileName = `${msg.id}_${fileUniqueId}.${ext}`;

		return withFileLog(context, msg.id, fileUniqueId, doc.size?.toJSNumber(), async (onBytes) => {
			const existing = await existingOnS3(control, fileName, subPath, fileUniqueId, fileType);
			if (existing) return existing;

			const size = doc.size?.toJSNumber();
			const { maxFileBytes } = downloadSettings();
			if (size !== undefined && size > maxFileBytes) {
				const tooLarge = new FileTooLargeError(size, maxFileBytes);
				if (!context.skipOversized) throw tooLarge;
				return { outcome: "skipped", attachments: [], reason: `code=${tooLarge.code} error=${tooLarge.message}` };
			}

			const location = new Api.InputDocumentFileLocation({
				id: doc.id,
				accessHash: doc.accessHash,
				fileReference: doc.fileReference,
				thumbSize: "",
			});
			throwIfFlooded(client, doc.dcId);
			return withSessionSlot(context, async () => {
				const uploaded: Promise<string | null> = S3UploadService.uploadStream(
					fileName,
					doc.mimeType ?? undefined,
					subPath,
					control.signal,
					async (sink) => {
						await downloadGuarded(client, location, doc.dcId, control, onBytes, sink);
						// Only the last part and the completion are left, and they report no progress.
						void control.withoutStall(() => uploaded.catch(() => null));
					},
				);
				const url = await uploaded;
				if (!url) return { outcome: "skipped", attachments: [] };
				return stored("done", fileUniqueId, fileType, url);
			});
		});
	}

	return [];
}

function stored(
	outcome: "done" | "exists",
	fileUniqueId: string,
	fileType: string,
	url: string,
): FileResult {
	return { outcome, attachments: [{ file_unique_id: fileUniqueId, file_type: fileType, url }] };
}

/** The file's result when it is already on S3, else null; the finished check counts as progress. */
async function existingOnS3(
	control: DownloadControl,
	fileName: string,
	subPath: string,
	fileUniqueId: string,
	fileType: string,
): Promise<FileResult | null> {
	const url = await S3UploadService.exists(S3UploadService.buildKey(fileName, subPath), control.signal);
	// exists() reads an aborted HEAD as "not there".
	control.throwIfAborted();
	control.progress();
	return url ? stored("exists", fileUniqueId, fileType, url) : null;
}

/** Refuses a download only for a flood wait above the threshold; teleproto sleeps through a shorter one. */
function throwIfFlooded(client: TelegramClient, dcId: number): void {
	const waitSeconds = floodWaitToReport(schedulerFloodWaitSeconds(client, dcId));
	if (waitSeconds > 0) throw new FloodWaitDownloadError(waitSeconds);
}

/**
 * Runs one file's download and upload under the job's per-session slot, if any.
 * The slot covers the upload too: download and upload run together until S3 has the file.
 */
async function withSessionSlot<T>(
	{ control, downloadSlot }: DownloadContext,
	work: () => Promise<T>,
): Promise<T> {
	control.throwIfAborted();
	if (!downloadSlot) return work();
	const release = await control.withoutStall(downloadSlot);
	try {
		return await work();
	} finally {
		release();
	}
}

/**
 * Downloads under the shared control. The timeout is the control's signal, not
 * teleproto's `requestTimeout`: teleproto resolves an aborted download with the
 * bytes it had so far instead of throwing, so only our own abort is detectable.
 */
async function downloadGuarded(
	client: TelegramClient,
	location: Api.TypeInputFileLocation,
	dcId: number,
	control: DownloadControl,
	onBytes: (received: number) => void,
	outputFile?: UploadSink,
): Promise<Buffer> {
	// Checked again here: a flood wait can begin while the job waits for its slot.
	throwIfFlooded(client, dcId);
	control.throwIfAborted();

	const untrack = control.track(() => floodWaitBehindTimeout(client, dcId));
	try {
		const result = await client.downloadFile(location, {
			dcId,
			signal: control.signal,
			outputFile,
			progressCallback: (downloaded) => {
				onBytes(downloaded.toJSNumber());
				control.progress();
			},
		});
		control.throwIfAborted();
		control.progress();
		return toBuffer(result);
	} catch (error) {
		control.throwIfAborted();
		throw error;
	} finally {
		untrack();
	}
}

/**
 * Uploads with the stall clock stopped, since a single PutObject reports no
 * progress; the deadline still bounds it, and an abort cancels the request.
 */
async function uploadGuarded(
	control: DownloadControl,
	buffer: Buffer,
	fileName: string,
	contentType: string | undefined,
	subPath: string,
): Promise<string> {
	control.throwIfAborted();
	try {
		return await control.withoutStall(() =>
			S3UploadService.upload(buffer, fileName, contentType, subPath, control.signal),
		);
	} catch (error) {
		control.throwIfAborted();
		throw error;
	}
}

/** One log line per file, whether it finished, failed or was aborted. */
async function withFileLog(
	context: DownloadContext,
	messageId: number,
	fileUniqueId: string,
	size: number | undefined,
	work: (onBytes: (received: number) => void) => Promise<FileResult>,
): Promise<S3Attachment[]> {
	const startedAt = Date.now();
	let received = 0;
	const fields = () =>
		`[DownloadAttachments] file session=${context.session} peer=${logSafe(context.logPeer)} message=${messageId} file=${fileUniqueId} ms=${Date.now() - startedAt} bytes=${received}${size ? ` size=${size}` : ""}`;
	try {
		const { attachments, outcome, reason } = await work((value) => {
			received = value;
		});
		console.log(`${fields()} outcome=${outcome}${reason ? ` ${logText(reason)}` : ""}`);
		return attachments;
	} catch (error) {
		const mapped = asFloodError(error);
		const { code, errorMessage } = mapped as { code?: unknown; errorMessage?: unknown };
		const message = mapped instanceof Error ? mapped.message : String(mapped);
		const telegram = typeof errorMessage === "string" ? ` telegram=${errorMessage}` : "";
		console.warn(
			`${fields()} outcome=${context.control.isOwnAbort(error) ? "aborted" : "failed"} ${logText(context.redact(`code=${String(code ?? "none")}${telegram} error=${message}`))}`,
		);
		throw error;
	}
}

const INT64_MIN = bigInt("-9223372036854775808");
const INT64_MAX = bigInt("9223372036854775807");

/** Telegram's answers to a channel id + access hash pair it does not accept for this account. */
const ACCESS_HASH_REJECTED = new Set(["CHANNEL_INVALID", "CHANNEL_PRIVATE", "PEER_ID_INVALID"]);

/** The channel built from the caller's access hash, or undefined when either value is unusable. */
function channelFromAccessHash(
	channel: string,
	accessHash: string | undefined,
): Api.TypeInputChannel | undefined {
	// The regexes also keep out forms bigInt parses loosely ("1e5", usernames).
	if (typeof accessHash !== "string" || !/^-?\d+$/.test(accessHash) || !/^-?\d+$/.test(channel)) {
		return undefined;
	}
	const hash = bigInt(accessHash);
	if (hash.lesser(INT64_MIN) || hash.greater(INT64_MAX)) return undefined;
	return utils.getInputChannel(TelegramUtils.inputPeerChannel(channel, accessHash)) as Api.TypeInputChannel;
}

/** True when `peer` names the same channel as the numeric `channel`, in "-100<id>" or bare form. */
function peerIsChannel(peer: string, channel: string): boolean {
	return /^-?\d+$/.test(peer) && TelegramUtils.bareChannelId(peer) === TelegramUtils.bareChannelId(channel);
}

/**
 * GetMessages for the given ids; resolves the peer and channel first, retrying once after a dialog refresh.
 * A usable `accessHash` with `channel`, and a `peer` naming that channel, skips both lookups; if Telegram
 * rejects that pair, the lookup path runs once instead. When that lookup path fails without a Telegram
 * error of its own, Telegram's rejection is thrown, as it says why the channel is unreadable.
 */
async function fetchMessages(
	tc: TelegramClient,
	peer: string,
	channel: string | undefined,
	messageIds: number[],
	accessHash?: string,
): Promise<Api.TypeMessage[]> {
	// The hash path skips resolve(peer), and peer is still the S3 key prefix, so a peer that is not
	// this channel takes the lookup path, which validates it as it always has.
	const supplied =
		channel && peerIsChannel(peer, channel) ? channelFromAccessHash(channel, accessHash) : undefined;
	let rejected: unknown;
	if (supplied) {
		try {
			const rawResult = await tc.invoke(
				new Api.channels.GetMessages({
					channel: supplied,
					id: messageIds.map((msgId) => new Api.InputMessageID({ id: msgId })),
				}),
			);
			return "messages" in rawResult ? (rawResult.messages as Api.TypeMessage[]) : [];
		} catch (error) {
			const code = TelegramUtils.telegramErrorCode(error);
			if (!code || !ACCESS_HASH_REJECTED.has(code)) throw error;
			rejected = error;
			console.warn(
				`[DownloadAttachments] access hash rejected channel=${logSafe(channel)} telegram=${code}, resolving the channel instead`,
			);
		}
	}

	try {
		return await fetchMessagesByLookup(tc, peer, channel, messageIds);
	} catch (error) {
		// A Telegram error from the lookup (a flood wait, a dead session) has its own handling downstream; keep it.
		throw rejected !== undefined && !TelegramUtils.telegramErrorCode(error) ? rejected : error;
	}
}

async function fetchMessagesByLookup(
	tc: TelegramClient,
	peer: string,
	channel: string | undefined,
	messageIds: number[],
): Promise<Api.TypeMessage[]> {
	const resolve = async (entity: string) => {
		try {
			return await tc.getInputEntity(entity);
		} catch {
			await tc.getDialogs({ limit: 200 });
			return tc.getInputEntity(entity);
		}
	};

	// GetMessages does not take the peer, but an unknown peer has always failed here.
	await resolve(peer);

	const inputIds = messageIds.map((msgId) => new Api.InputMessageID({ id: msgId }));

	const rawResult: Api.messages.TypeMessages = channel
		? await tc.invoke(
				new Api.channels.GetMessages({ channel: await resolve(channel), id: inputIds }),
			)
		: await tc.invoke(new Api.messages.GetMessages({ id: inputIds }));

	return "messages" in rawResult ? (rawResult.messages as Api.TypeMessage[]) : [];
}

function toBuffer(result: string | Buffer | undefined): Buffer {
	if (Buffer.isBuffer(result)) return result;
	if (typeof result === "string") return Buffer.from(result, "binary");
	return Buffer.alloc(0);
}

/** Skips the reply to a caller that already left; sending would only run serializers and hooks for a dead socket. */
function sendIfConnected(reply: FastifyReply, response: SuccessResponse | ErrorResponse): void {
	if (reply.sent || reply.raw.destroyed) return;
	response.send(reply);
}

/**
 * Aborts `control` when the caller goes away, also when it left before the
 * handler ran (`close` has fired then). Returns the listener cleanup.
 */
function abortWhenCallerLeaves(reply: FastifyReply, control: DownloadControl): () => void {
	// The response stream closes before anything is written only when the caller went away.
	const onClose = () => {
		if (!reply.raw.writableEnded) {
			control.abort(abortedError("Caller disconnected before the download finished"));
		}
	};
	reply.raw.once("close", onClose);
	if (reply.raw.destroyed) onClose();
	return () => reply.raw.off("close", onClose);
}

/** A download route's error reply: flood waits as 429, session string removed. */
function downloadErrorResponse(error: unknown, redact: (text: string) => string): ErrorResponse {
	const response = ErrorResponse.fromError(asFloodError(error));
	return new ErrorResponse(redact(response.message), response.statusCode);
}

function downloadStatusMessage(view: DownloadJobView<S3Attachment[]>): string {
	if (view.status === "done") return "Attachments downloaded and uploaded successfully";
	if (view.status === "failed") return "Attachment download failed";
	return "Attachment download is running";
}

export class MessageRoute extends BaseRoute {
	private readonly downloadJobs = new DownloadJobRegistry<S3Attachment[]>();

	async register(fastify: FastifyInstance): Promise<void> {
		/**
		 * Sends a message to a peer with optional media attachments.
		 *
		 * - No attachments         → messages.SendMessage
		 * - Single attachment      → messages.SendMedia
		 * - Multiple attachments   → messages.SendMultiMedia (album; caption on first item)
		 *
		 * Each URL is downloaded server-side and uploaded to Telegram before sending.
		 */
		fastify.post(
			"/messages/SendMessage",
			async (request: FastifyRequest, reply: FastifyReply) => {
			const {
				sessionId,
				peer,
				message = "",
				replyToMsgId = 0,
				topMsgId = 0,
				silent = false,
				background = false,
				scheduleDate = 0,
				photos = [],
				videos = [],
				files = [],
				voices = [],
				voiceDurations = [],
				entities: rawEntities,
			} = request.body as {
				sessionId: string;
				peer: string;
				message?: string;
				replyToMsgId?: number;
				topMsgId?: number;
				silent?: boolean;
				background?: boolean;
				scheduleDate?: number;
				photos?: string[];
				videos?: string[];
				files?: string[];
				voices?: string[];
				voiceDurations?: number[];
				entities?: RawMessageEntity[];
			};


				if (!sessionId || !peer) {
					return new ErrorResponse("sessionId and peer are required", 400).send(
						reply,
					);
				}

				// Checked before anything is sent: a bad duration on a later voice would
				// otherwise fail after the earlier ones were delivered, and a retry
				// would send those twice.
				if (
					!Array.isArray(voiceDurations) ||
					!voiceDurations.every(
						(duration) =>
							Number.isFinite(duration) &&
							duration >= 0 &&
							duration <= MAX_VOICE_DURATION,
					)
				) {
					return new ErrorResponse(
						`voiceDurations must be an array of numbers from 0 to ${MAX_VOICE_DURATION}`,
						400,
					).send(reply);
				}

				const hasVisual = photos.length > 0 || videos.length > 0;
				const hasDocs = files.length > 0;
				const hasVoices = voices.length > 0;

				// Telegram does not allow mixing visual media (photos/videos) with
				// documents in the same request, and voice notes cannot be part of
				// any album. Reject early with a clear message.
				if ((hasVisual && hasDocs) || (hasVoices && (hasVisual || hasDocs))) {
					return new ErrorResponse(
						"Cannot mix photos/videos, files and voices in the same request. Send them in separate requests.",
						400,
					).send(reply);
				}

				const visualMedia: MediaEntry[] = [
					...photos.map((url) => ({ url, type: "photo" as const })),
					...videos.map((url) => ({ url, type: "video" as const })),
				];
				const docMedia: MediaEntry[] = files.map((url) => ({
					url,
					type: "file" as const,
				}));
				const voiceMedia: MediaEntry[] = voices.map((url, index) => ({
					url,
					type: "voice" as const,
					duration: Math.round(voiceDurations[index] ?? 0),
				}));

				const trace = new SendTrace(
					// Whitespace replaced so a crafted peer cannot start a fake log line.
					`user=${TelegramClientService.telegramUserIdOf(sessionId) ?? "unpooled"} peer=${String(peer).replace(/\s/g, "_")}${topMsgId ? ` topic=${topMsgId}` : ""}`,
					sendDeadlineMs(),
					visualMedia.length + docMedia.length + voiceMedia.length > 0,
				);

				try {
					const results = await trace.run(() => this.withTelegramSession(
						sessionId,
						async (clientService) => {
							const tc = clientService.getClient();
							const sent: unknown[] = [];

							// GramJS requires peers to be in its in-memory entity cache.
							// On a fresh process start the cache is empty; calling getDialogs
							// populates it. We attempt resolution first (fast path), and only
							// fetch dialogs if it fails (slow path, once per missing peer).
							const resolvedPeer = await trace.step("resolve", async () => {
								try {
									return await tc.getInputEntity(peer);
								} catch {
									await tc.getDialogs({ limit: 200 });
									return tc.getInputEntity(peer);
								}
							});

							// Mentions in the entities are resolved through Telegram.
							const entities = rawEntities?.length
								? await trace.step("entities", () => TelegramUtils.buildEntities(rawEntities, tc))
								: await TelegramUtils.buildEntities(rawEntities, tc);

							const commonFlags = {
								silent,
								background,
								...(scheduleDate && { scheduleDate }),
								...((replyToMsgId || topMsgId) && {
									replyTo: new Api.InputReplyToMessage({
										replyToMsgId: replyToMsgId || topMsgId,
										...(topMsgId && { topMsgId }),
									}),
								}),
							};

							// No media at all → plain text message
							if (
								visualMedia.length === 0 &&
								docMedia.length === 0 &&
								voiceMedia.length === 0
							) {
							const r = await trace.step("SendMessage", () =>
								tc.invoke(
									new Api.messages.SendMessage({
										peer: resolvedPeer,
										message,
										...commonFlags,
										...(entities && { entities }),
										randomId: TelegramUtils.randomId(),
									}),
								),
							);
							sent.push(r);
							await trace.step("capture", () =>
								clientService.captureSentResult(r, {
									peer: resolvedPeer,
									message,
									entities,
									replyToMessageId: replyToMsgId || topMsgId || undefined,
								}),
								{ evenAfterDeadline: true },
							);
							return sent;
							}

							/**
							 * Sends a group of MediaEntry items as a single message or album.
							 * Caption is placed on the first item of each group.
							 * Uses messages.UploadMedia to pre-register each file with
							 * Telegram before building the album — required to avoid MEDIA_INVALID.
							 */
							const sendGroup = async (
								group: MediaEntry[],
								caption: string,
								part = "",
							): Promise<void> => {
								if (group.length === 0) return;

								if (group.length === 1) {
									const media = await TelegramUtils.uploadMedia(
										tc,
										group[0].url,
										group[0].type,
										group[0].duration,
										trace,
										part,
									);
								const r = await trace.step(`SendMedia${part}`, () =>
									tc.invoke(
										new Api.messages.SendMedia({
											peer: resolvedPeer,
											media,
											message: caption,
											...commonFlags,
											...(caption && entities ? { entities } : {}),
											randomId: TelegramUtils.randomId(),
										}),
									),
								);
								sent.push(r);
								await trace.step("capture", () =>
									clientService.captureSentResult(r, {
										peer: resolvedPeer,
										message: caption,
										entities: caption ? entities : undefined,
									}),
									{ evenAfterDeadline: true },
								);
								return;
								}

								// Upload each file and pre-register it with Telegram
								const albumPart = (index: number) => ` ${index + 1}/${group.length}`;
								const uploadedInputMedia = await Promise.all(
									group.map(({ url, type }, index) =>
										TelegramUtils.uploadMedia(tc, url, type, 0, trace, albumPart(index)),
									),
								);

								const registeredMedia = await Promise.all(
									uploadedInputMedia.map((media: Api.TypeInputMedia, index: number) =>
										trace.step(`UploadMedia${albumPart(index)}`, () =>
											tc.invoke(
												new Api.messages.UploadMedia({
													peer: resolvedPeer,
													media,
												}),
											),
										),
									),
								);

								// Convert MessageMedia → InputMedia for InputSingleMedia
								const resolvedInputMedia = registeredMedia.map(
									(m: Api.TypeMessageMedia) => {
										if (
											m.className === "MessageMediaPhoto" &&
											(m as Api.MessageMediaPhoto).photo?.className === "Photo"
										) {
											const photo = (m as Api.MessageMediaPhoto)
												.photo as Api.Photo;
											return new Api.InputMediaPhoto({
												id: new Api.InputPhoto({
													id: photo.id,
													accessHash: photo.accessHash,
													fileReference: photo.fileReference,
												}),
											});
										}

										if (
											m.className === "MessageMediaDocument" &&
											(m as Api.MessageMediaDocument).document?.className ===
												"Document"
										) {
											const doc = (m as Api.MessageMediaDocument)
												.document as Api.Document;
											return new Api.InputMediaDocument({
												id: new Api.InputDocument({
													id: doc.id,
													accessHash: doc.accessHash,
													fileReference: doc.fileReference,
												}),
											});
										}

										throw new Error(
											`Unexpected media type from UploadMedia: ${m.className}`,
										);
									},
								);

								// Caption on the first item only
							const multiMedia = resolvedInputMedia.map(
								(media: Api.TypeInputMedia, index: number) =>
									new Api.InputSingleMedia({
										media,
										randomId: TelegramUtils.randomId(),
										message: index === 0 ? caption : "",
										...(index === 0 && caption && entities
											? { entities }
											: {}),
									}),
							);

								const r = await trace.step("SendMultiMedia", () =>
									tc.invoke(
										new Api.messages.SendMultiMedia({
											peer: resolvedPeer,
											multiMedia,
											...commonFlags,
										}),
									),
								);
								sent.push(r);
								await trace.step("capture", () =>
									clientService.captureSentResult(r, {
										peer: resolvedPeer,
										message: caption,
										entities: caption ? entities : undefined,
									}),
									{ evenAfterDeadline: true },
								);
							};

							// Send visual media (photos + videos) first, carrying the caption.
							// Documents are sent as a follow-up group without a repeated caption.
							await sendGroup(visualMedia, message);
							await sendGroup(
								docMedia,
								visualMedia.length === 0 ? message : "",
							);

							// Voice notes cannot be grouped into albums — send each as
							// its own message, with the caption on the first one only.
							for (let i = 0; i < voiceMedia.length; i++) {
								await sendGroup(
									[voiceMedia[i]],
									i === 0 ? message : "",
									voiceMedia.length > 1 ? ` ${i + 1}/${voiceMedia.length}` : "",
								);
							}

							return sent;
						},
					));

					new SuccessResponse(results, "Message sent successfully").send(reply);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);
		/**
		 * Reacts to a message with a UTF-8 emoji.
		 * Omit `reaction` to remove an existing reaction.
		 */
		fastify.post(
			"/messages/SendReaction",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					peer,
					msgId,
					reaction,
					big = false,
				} = request.body as {
					sessionId: string;
					peer: string;
					msgId: number;
					reaction?: string;
					big?: boolean;
				};

				if (!sessionId || !peer || !msgId) {
					return new ErrorResponse(
						"sessionId, peer and msgId are required",
						400,
					).send(reply);
				}

				try {
					const result = await this.withTelegramSession(sessionId, (client) =>
						client.getClient().invoke(
							new Api.messages.SendReaction({
								peer,
								msgId,
								big,
								...(reaction && {
									reaction: [new Api.ReactionEmoji({ emoticon: reaction })],
								}),
							}),
						),
					);

					new SuccessResponse(result, "Reaction sent successfully").send(reply);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);
		/**
		 * Marks messages in a chat as read up to (and including) the given message ID.
		 * Pass maxId: 0 to mark the entire history as read.
		 */
		fastify.post(
			"/messages/ReadHistory",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					peer,
					maxId = 0,
				} = request.body as {
					sessionId: string;
					peer: string;
					maxId?: number;
				};

				if (!sessionId || !peer) {
					return new ErrorResponse("sessionId and peer are required", 400).send(
						reply,
					);
				}

				try {
					const result = await this.withTelegramSession(sessionId, (client) =>
						client
							.getClient()
							.invoke(new Api.messages.ReadHistory({ peer, maxId })),
					);

					new SuccessResponse(result, "History marked as read").send(reply);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);

		fastify.post(
			"/messages/ReceivedMessages",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const { sessionId, maxId = 0 } = request.body as {
					sessionId: string;
					maxId?: number;
				};

				if (!sessionId) {
					return new ErrorResponse("sessionId is required", 400).send(reply);
				}

				try {
					const result = await this.withTelegramSession(sessionId, (client) =>
						client
							.getClient()
							.invoke(new Api.messages.ReceivedMessages({ maxId })),
					);

					new SuccessResponse(
						result,
						"Received messages fetched successfully",
					).send(reply);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);

		/**
		 * Fetches messages by ID from a private chat / basic group, or from a
		 * channel / supergroup when `channel` is supplied.
		 *
		 * - Omit `channel` for private chats and basic groups.
		 * - Supply `channel` (username, numeric ID, or `t.me` link) for
		 *   supergroups and channels.
		 * - Set `downloadMedia: true` to synchronously download each message's
		 *   photo / document and inject an `attachments` array into every message.
		 */
		fastify.post(
			"/messages/GetMessages",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					id,
					channel,
					downloadMedia = false,
				} = request.body as {
					sessionId: string;
					id: number[];
					channel?: string;
					downloadMedia?: boolean;
				};

				if (!sessionId || !id?.length) {
					return new ErrorResponse("sessionId and id are required", 400).send(
						reply,
					);
				}

				// With downloadMedia the whole request gets DownloadAttachments' budget and disconnect
				// handling; without it, it is unbounded as before.
				const { budgetMs } = downloadSettings();
				const control = new DownloadControl({
					deadlineMs: budgetMs,
					deadlineMessage: `GetMessages media download did not finish within ${budgetMs} ms`,
				});
				const redact = sessionRedactor(sessionId);
				const stopWatchingCaller = downloadMedia
					? abortWhenCallerLeaves(reply, control)
					: () => {};

				try {
					if (downloadMedia) control.throwIfAborted();
					const work = this.withTelegramSession(
						sessionId,
						async (clientService) => {
							const tc = clientService.getClient();
							const inputIds = id.map(
								(msgId) => new Api.InputMessageID({ id: msgId }),
							);

							let rawResult: Api.messages.TypeMessages;

							if (channel) {
								let resolvedChannel: Awaited<
									ReturnType<typeof tc.getInputEntity>
								>;
								try {
									resolvedChannel = await tc.getInputEntity(channel);
								} catch {
									await tc.getDialogs({ limit: 200 });
									resolvedChannel = await tc.getInputEntity(channel);
								}

								rawResult = await tc.invoke(
									new Api.channels.GetMessages({
										channel: resolvedChannel,
										id: inputIds,
									}),
								);
							} else {
								rawResult = await tc.invoke(
									new Api.messages.GetMessages({ id: inputIds }),
								);
							}

							if (!downloadMedia) return rawResult;

							const rawMessages: Api.TypeMessage[] =
								"messages" in rawResult
									? (rawResult.messages as Api.TypeMessage[])
									: [];

							const attachmentsMap = new Map<number, S3Attachment[]>();

							await Promise.all(
								rawMessages.map(async (msg) => {
									if (!(msg instanceof Api.Message)) return;
									const peerId = channel ?? sessionId;
									const entries = await downloadAndUploadToS3(tc, msg, peerId, {
										control,
										session: sessionTag(sessionId),
										logPeer: channel ?? "private",
										redact,
										skipOversized: true,
									});
									if (entries.length > 0) {
										attachmentsMap.set(msg.id, entries);
									}
								}),
							);

							const serialized = JSON.parse(JSON.stringify(rawResult)) as {
								messages?: Array<Record<string, unknown>>;
								[key: string]: unknown;
							};

							if (serialized.messages) {
								for (const msg of serialized.messages) {
									const entries = attachmentsMap.get(msg.id as number);
									if (entries) {
										msg.attachments = entries;
									}
								}
							}

							return serialized;
						},
					);
					const result = downloadMedia ? await control.race(work) : await work;

					sendIfConnected(reply, new SuccessResponse(result, "Messages fetched successfully"));
				} catch (error: unknown) {
					sendIfConnected(reply, downloadErrorResponse(error, redact));
				} finally {
					stopWatchingCaller();
					control.abort(abortedError("GetMessages already answered"));
				}
			},
		);

		/**
		 * Deletes messages by ID.
		 * `revoke: true`  — deletes for everyone.
		 * `revoke: false` — deletes only for the current user (default).
		 *
		 * Note: this method works for private chats and basic groups.
		 * For supergroups/channels use channels.DeleteMessages instead.
		 */
		fastify.post(
			"/messages/DeleteMessages",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					id,
					revoke = false,
				} = request.body as {
					sessionId: string;
					id: string[];
					revoke?: boolean;
				};

				if (!sessionId || !id?.length) {
					return new ErrorResponse("sessionId and id are required", 400).send(
						reply,
					);
				}

				try {
					const deletedIds = id.map(Number);
					const result = await this.withTelegramSession(sessionId, async (client) => {
						const affectedMessages = await client
							.getClient()
							.invoke(new Api.messages.DeleteMessages({ id: deletedIds, revoke }));
						await client.captureSentResult(affectedMessages, { peer: undefined, deletedIds });
						return affectedMessages;
					});

					new SuccessResponse(result, "Messages deleted successfully").send(
						reply,
					);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);

		/**
		 * Edits an existing message.
		 *
		 * - `message`      — new text content (optional if only replacing media)
		 * - `media`        — URL to replace the attached media (photo / video / file)
		 * - `mediaType`    — required when `media` is supplied: "photo" | "video" | "file"
		 * - `entities`     — formatting entities (bold, italic, textUrl, etc.)
		 * - `noWebpage`    — suppress link preview
		 * - `invertMedia`  — place media below the caption instead of above
		 * - `scheduleDate` — Unix timestamp to schedule the edit for later
		 *
		 * Works for private chats, basic groups, and channels/supergroups
		 * (admin with edit-messages permission required for the latter).
		 */
		fastify.post(
			"/messages/EditMessage",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					peer,
					id,
					message,
					media: mediaUrl,
					mediaType,
					entities: rawEntities,
					noWebpage = false,
					invertMedia = false,
					scheduleDate = 0,
				} = request.body as {
					sessionId: string;
					peer: string;
					id: number;
					message?: string;
					media?: string;
					mediaType?: MediaType;
					entities?: RawMessageEntity[];
					noWebpage?: boolean;
					invertMedia?: boolean;
					scheduleDate?: number;
				};

				if (!sessionId || !peer || !id) {
					return new ErrorResponse(
						"sessionId, peer and id are required",
						400,
					).send(reply);
				}

				if (!message && !mediaUrl) {
					return new ErrorResponse(
						"At least one of message or media is required",
						400,
					).send(reply);
				}

				if (mediaUrl && !mediaType) {
					return new ErrorResponse(
						"mediaType is required when media is supplied",
						400,
					).send(reply);
				}


				try {
					const result = await this.withTelegramSession(
						sessionId,
						async (clientService) => {
							const tc = clientService.getClient();

							let resolvedPeer: Awaited<ReturnType<typeof tc.getInputEntity>>;
							try {
								resolvedPeer = await tc.getInputEntity(peer);
							} catch {
								await tc.getDialogs({ limit: 200 });
								resolvedPeer = await tc.getInputEntity(peer);
							}

							const entities = await TelegramUtils.buildEntities(rawEntities, tc);

							const uploadedMedia = mediaUrl
								? await TelegramUtils.uploadMedia(tc, mediaUrl, mediaType!)
								: undefined;

							const editResult = await tc.invoke(
								new Api.messages.EditMessage({
									peer: resolvedPeer,
									id,
									...(message !== undefined && { message }),
									...(uploadedMedia && { media: uploadedMedia }),
									...(entities && { entities }),
									...(noWebpage && { noWebpage }),
									...(invertMedia && { invertMedia }),
									...(scheduleDate && { scheduleDate }),
								}),
							);
							await clientService.captureSentResult(editResult, { peer: resolvedPeer });
							return editResult;
						},
					);

					new SuccessResponse(result, "Message edited successfully").send(reply);
				} catch (error: unknown) {
					ErrorResponse.fromError(error).send(reply);
				}
			},
		);

		/**
		 * Downloads all media attachments from the specified messages via GramJS,
		 * uploads them to S3, and returns permanent public URLs.
		 *
		 * Supports photos, documents, videos, and audio files.
		 * Requires S3 to be configured (S3_BUCKET, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY).
		 *
		 * - Omit `channel` for private chats and basic groups.
		 * - Supply `channel` for supergroups and channels, with its `accessHash` when
		 *   known: the session's entity cache may not hold the channel.
		 *
		 * Answers 504 once DOWNLOAD_ATTACHMENTS_BUDGET_MS runs out (kept under the
		 * 60 s proxy limit), 429 FLOOD_WAIT_N on a flood wait above
		 * DOWNLOAD_FLOOD_WAIT_THRESHOLD_SECONDS and 413 FILE_TOO_LARGE above
		 * DOWNLOAD_MAX_FILE_BYTES; downloads stop then, and when the caller disconnects.
		 * A shorter flood wait is slept through within the budget.
		 */
		fastify.post(
			"/messages/DownloadAttachments",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const {
					sessionId,
					peer,
					messageIds,
					channel,
					accessHash,
				} = request.body as {
					sessionId: string;
					peer: string;
					messageIds: number[];
					channel?: string;
					accessHash?: string;
				};

				if (!sessionId || !peer || !messageIds?.length) {
					return new ErrorResponse(
						"sessionId, peer and messageIds are required",
						400,
					).send(reply);
				}

				if (!S3UploadService.isConfigured()) {
					return new ErrorResponse(
						"S3 storage is not configured. Set S3_BUCKET, S3_ACCESS_KEY_ID, and S3_SECRET_ACCESS_KEY.",
						500,
					).send(reply);
				}

				const startedAt = Date.now();
				const session = sessionTag(sessionId);
				const redact = sessionRedactor(sessionId);
				const { budgetMs } = downloadSettings();
				const control = new DownloadControl({
					deadlineMs: budgetMs,
					deadlineMessage: `DownloadAttachments did not finish within ${budgetMs} ms`,
				});
				const stopWatchingCaller = abortWhenCallerLeaves(reply, control);
				const logRequest = (outcome: string, status: number, detail = "") =>
					console[status === 200 ? "log" : "warn"](
						`[DownloadAttachments] request session=${session} peer=${logSafe(peer)} messages=${logSafe(String(messageIds))} outcome=${outcome} status=${status} ms=${Date.now() - startedAt}${detail}`,
					);

				try {
					control.throwIfAborted();
					const result = await control.race(
						this.withTelegramSession(sessionId, async (clientService) => {
							const tc = clientService.getClient();
							const rawMessages = await fetchMessages(tc, peer, channel, messageIds, accessHash);
							control.throwIfAborted();

							const results: Array<{ messageId: number; attachments: S3Attachment[] }> = [];

							await Promise.all(
								rawMessages.map(async (msg) => {
									if (!(msg instanceof Api.Message)) return;
									const attachments = await downloadAndUploadToS3(tc, msg, peer, {
										control,
										session,
										logPeer: peer,
										redact,
									});
									if (attachments.length > 0) {
										results.push({
											messageId: msg.id,
											attachments,
										});
									}
								}),
							);

							return results;
						}),
					);

					sendIfConnected(
						reply,
						new SuccessResponse(result, "Attachments downloaded and uploaded successfully"),
					);
					logRequest("done", 200);
				} catch (error: unknown) {
					const response = downloadErrorResponse(error, redact);
					logRequest(
						control.isOwnAbort(error) ? "aborted" : "failed",
						response.statusCode,
						` error=${logText(response.message)}`,
					);
					sendIfConnected(reply, response);
				} finally {
					stopWatchingCaller();
					// Stops sibling downloads still running after one of them failed.
					control.abort(abortedError("DownloadAttachments already answered"));
				}
			},
		);

		/**
		 * Starts (or joins) a background download of one message's attachments to
		 * S3 and answers within DOWNLOAD_START_GRACE_MS: `done` with the URLs when
		 * it finished in time (e.g. already on S3), else `running` with a job id
		 * for GetDownloadStatus. Takes `channel` and `accessHash` like DownloadAttachments.
		 */
		fastify.post(
			"/messages/StartDownloadAttachments",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const { sessionId, peer, messageId, channel, accessHash } = (request.body ?? {}) as {
					sessionId?: string;
					peer?: string;
					messageId?: number;
					channel?: string;
					accessHash?: string;
				};

				if (
					!sessionId ||
					!peer ||
					typeof messageId !== "number" ||
					!Number.isInteger(messageId) ||
					messageId <= 0
				) {
					return new ErrorResponse(
						"sessionId, peer and messageId are required",
						400,
					).send(reply);
				}

				if (!S3UploadService.isConfigured()) {
					return new ErrorResponse(
						"S3 storage is not configured. Set S3_BUCKET, S3_ACCESS_KEY_ID, and S3_SECRET_ACCESS_KEY.",
						500,
					).send(reply);
				}

				const session = sessionTag(sessionId);
				const redact = sessionRedactor(sessionId);
				const job = this.downloadJobs.start({
					// Not the access hash: a repeat start with or without it joins the same download.
					key: JSON.stringify([sessionId, peer, messageId, channel ?? null]),
					sessionKey: sessionId,
					messageId,
					logLabel: `session=${session} peer=${logSafe(peer)} message=${messageId}`,
					redact,
					run: (control, downloadSlot) =>
						this.withTelegramSession(sessionId, async (clientService) => {
							control.progress();
							const tc = clientService.getClient();
							const [msg] = await fetchMessages(tc, peer, channel, [messageId], accessHash);
							control.throwIfAborted();
							control.progress();
							if (!(msg instanceof Api.Message)) return [];
							return downloadAndUploadToS3(tc, msg, peer, {
								control,
								session,
								logPeer: peer,
								redact,
								downloadSlot,
							});
						}),
				});

				const view = await this.downloadJobs.waitFor(
					job,
					downloadSettings().startGraceMs,
				);
				sendIfConnected(reply, new SuccessResponse(view, downloadStatusMessage(view)));
			},
		);

		/** Current state of a StartDownloadAttachments job; 404 once it expired or never existed. */
		fastify.post(
			"/messages/GetDownloadStatus",
			async (request: FastifyRequest, reply: FastifyReply) => {
				const { jobId } = (request.body ?? {}) as { jobId?: string };

				if (!jobId || typeof jobId !== "string") {
					return new ErrorResponse("jobId is required", 400).send(reply);
				}

				const job = this.downloadJobs.find(jobId);
				if (!job) {
					return new ErrorResponse("Download job not found or expired", 404).send(reply);
				}

				new SuccessResponse(job.view, downloadStatusMessage(job.view)).send(reply);
			},
		);

	/**
	 * Returns the conversation history for a given peer.
	 *
	 * Supports pagination via offsetId / offsetDate / addOffset.
	 * Use minId / maxId to bound the result window.
	 */
	fastify.post(
		"/messages/GetHistory",
		async (request: FastifyRequest, reply: FastifyReply) => {
			const {
				sessionId,
				peer,
				offsetId = 0,
				offsetDate = 0,
				addOffset = 0,
				limit = 100,
				maxId = 0,
				minId = 0,
				hash = 0,
			} = request.body as {
				sessionId: string;
				peer: string;
				offsetId?: number;
				offsetDate?: number;
				addOffset?: number;
				limit?: number;
				maxId?: number;
				minId?: number;
				hash?: number;
			};

			if (!sessionId || !peer) {
				return new ErrorResponse("sessionId and peer are required", 400).send(reply);
			}

			try {
				const result = await this.withTelegramSession(
					sessionId,
					async (clientService) => {
						const tc = clientService.getClient();

						let resolvedPeer: Awaited<ReturnType<typeof tc.getInputEntity>>;
						try {
							resolvedPeer = await tc.getInputEntity(peer);
						} catch {
							await tc.getDialogs({ limit: 200 });
							resolvedPeer = await tc.getInputEntity(peer);
						}

						const rawResult = await tc.invoke(
							new Api.messages.GetHistory({
								peer: resolvedPeer,
								offsetId,
								offsetDate,
								addOffset,
								limit,
								maxId,
								minId,
								hash: bigInt(hash),
						}),
					);

					return rawResult;
					},
				);

				new SuccessResponse(result, "History fetched successfully").send(reply);
			} catch (error: unknown) {
				ErrorResponse.fromError(error).send(reply);
			}
		},
	);

	fastify.post(
		"/messages/GetCustomEmojiDocuments",
		async (request: FastifyRequest, reply: FastifyReply) => {
			const { sessionId, documentIds } = request.body as {
				sessionId: string;
				documentIds: string[];
			};

			if (!sessionId || !documentIds?.length) {
				return new ErrorResponse(
					"sessionId and documentIds are required",
					400,
				).send(reply);
			}

			try {
				const result = await this.withTelegramSession(
					sessionId,
					async (clientService) => {
						const tc = clientService.getClient();

						const documents = await tc.invoke(
							new Api.messages.GetCustomEmojiDocuments({
								documentId: documentIds.map((documentId) => bigInt(documentId)),
							}),
						);

						return documents.map((document) => {
							const customEmojiAttr = document instanceof Api.Document
								? document.attributes.find(
										(attribute) => attribute instanceof Api.DocumentAttributeCustomEmoji,
								  ) as Api.DocumentAttributeCustomEmoji | undefined
								: undefined;

							return {
								documentId: document instanceof Api.Document
									? document.id.toString()
									: null,
								alt: customEmojiAttr?.alt ?? null,
							};
						});
					},
				);

				new SuccessResponse(result, "Custom emoji documents fetched successfully").send(reply);
			} catch (error: unknown) {
				ErrorResponse.fromError(error).send(reply);
			}
		},
	);

	/**
	 * Returns the current user's dialog list (chats, groups, channels).
	 *
	 * Supports pagination via offsetDate / offsetId / offsetPeer.
	 * Set excludePinned: true to omit pinned dialogs.
	 * Use folderId to list dialogs inside a specific folder.
	 */
	fastify.post(
		"/messages/GetDialogs",
		async (request: FastifyRequest, reply: FastifyReply) => {
			const {
				sessionId,
				offsetDate = 0,
				offsetId = 0,
				offsetPeer = "me",
				limit = 100,
				hash = 0,
				excludePinned = false,
				folderId,
			} = request.body as {
				sessionId: string;
				offsetDate?: number;
				offsetId?: number;
				offsetPeer?: string;
				limit?: number;
				hash?: number;
				excludePinned?: boolean;
				folderId?: number;
			};

			if (!sessionId) {
				return new ErrorResponse("sessionId is required", 400).send(reply);
			}

			try {
				const result = await this.withTelegramSession(
					sessionId,
					async (clientService) => {
						const tc = clientService.getClient();

						let resolvedOffsetPeer: Awaited<ReturnType<typeof tc.getInputEntity>>;
						try {
							resolvedOffsetPeer = await tc.getInputEntity(offsetPeer);
						} catch {
							await tc.getDialogs({ limit: 200 });
							resolvedOffsetPeer = await tc.getInputEntity(offsetPeer);
						}

						return tc.invoke(
							new Api.messages.GetDialogs({
								offsetDate,
								offsetId,
								offsetPeer: resolvedOffsetPeer,
								limit,
							hash: bigInt(hash),
							excludePinned,
								...(folderId !== undefined && { folderId }),
							}),
						);
					},
				);

				new SuccessResponse(result, "Dialogs fetched successfully").send(reply);
			} catch (error: unknown) {
				ErrorResponse.fromError(error).send(reply);
			}
		},
	);
}
}
