import { Api, TelegramClient, errors, utils } from "teleproto";
import { CustomFile } from "teleproto/client/uploads";
import { strippedPhotoToJpg } from "teleproto/Utils";
import bigInt from "big-integer";
import mime from "mime-types";
import { createHash } from "node:crypto";
import type { SendTrace } from "./SendTrace";

export type MediaType = "photo" | "video" | "file" | "voice";

/**
 * `remote` sizes are fetched with `upload.getFile` using `type` as the
 * thumbSize; `inline` sizes have no remote copy, so their bytes ship here.
 */
export type PhotoSizePick =
	| { kind: "remote"; type: string }
	| { kind: "inline"; type: string; jpeg: Buffer };

function largestByArea<T extends { w: number; h: number }>(
	sizes: T[],
): T | undefined {
	return sizes.reduce<T | undefined>(
		(best, size) =>
			!best || size.w * size.h >= best.w * best.h ? size : best,
		undefined,
	);
}

export interface RawMessageEntity {
	type: string;
	offset: number;
	length: number;
	url?: string;
	userId?: string | number;
	accessHash?: string | number;
	language?: string;
}

const ENTITY_FACTORIES: Record<
	string,
	(e: RawMessageEntity) => Api.TypeMessageEntity | null
> = {
	bold: (e) =>
		new Api.MessageEntityBold({ offset: e.offset, length: e.length }),
	italic: (e) =>
		new Api.MessageEntityItalic({ offset: e.offset, length: e.length }),
	underline: (e) =>
		new Api.MessageEntityUnderline({ offset: e.offset, length: e.length }),
	strike: (e) =>
		new Api.MessageEntityStrike({ offset: e.offset, length: e.length }),
	code: (e) =>
		new Api.MessageEntityCode({ offset: e.offset, length: e.length }),
	pre: (e) =>
		new Api.MessageEntityPre({
			offset: e.offset,
			length: e.length,
			language: e.language ?? "",
		}),
	spoiler: (e) =>
		new Api.MessageEntitySpoiler({ offset: e.offset, length: e.length }),
	blockquote: (e) =>
		new Api.MessageEntityBlockquote({ offset: e.offset, length: e.length }),
	textUrl: (e) => {
		if (!e.url) return null;
		return new Api.MessageEntityTextUrl({
			offset: e.offset,
			length: e.length,
			url: e.url,
		});
	},
};

async function buildMentionEntity(
	e: RawMessageEntity,
	client?: TelegramClient,
): Promise<Api.TypeMessageEntity | null> {
	if (e.userId == null) return null;
	const userId = bigInt(String(e.userId));

	let inputUser: Api.TypeInputUser | null = null;
	if (e.accessHash != null && String(e.accessHash) !== "") {
		inputUser = new Api.InputUser({ userId, accessHash: bigInt(String(e.accessHash)) });
	} else if (client) {
		try {
			inputUser = utils.getInputUser(await client.getInputEntity(userId));
		} catch {
			inputUser = null;
		}
	}
	if (!inputUser) return null;

	return new Api.InputMessageEntityMentionName({
		offset: e.offset,
		length: e.length,
		userId: inputUser,
	});
}

export type SessionProblemKind = "logged_out" | "frozen";

export type PeerType = "user" | "chat" | "channel";

const INT64_MIN = bigInt("-9223372036854775808");
const INT64_MAX = bigInt("9223372036854775807");

/** How many dialogs a peer lookup walks before giving up; bounded so a miss cannot run into a flood wait. */
const DIALOG_WALK_LIMIT = 1000;

export class PeerNotFoundError extends Error {
	readonly code = 404;

	constructor() {
		super("PEER_NOT_FOUND: this chat is not among the Telegram account's chats");
	}
}

export class TelegramUtils {
	static loggableErrorMessage(error: unknown): string {
		if (error instanceof Error && error.cause instanceof Error) return error.cause.message;
		return error instanceof Error ? error.message : "unknown error";
	}

	static floodWaitSeconds(error: unknown): number | null {
		return error instanceof errors.FloodWaitError ? error.seconds : null;
	}

	static classifySessionError(error: unknown): SessionProblemKind | null {
		if (TelegramUtils.isCredentialError(error)) return "logged_out";
		return TelegramUtils.telegramErrorCode(error) === "FROZEN_METHOD_INVALID" ? "frozen" : null;
	}

	static telegramErrorCode(error: unknown): string | null {
		if (!(error instanceof Error) || !("errorMessage" in error)) return null;

		const errorMessage = (error as Error & { errorMessage: unknown }).errorMessage;
		return typeof errorMessage === "string" && /^[A-Z][A-Z0-9_]*$/.test(errorMessage)
			? errorMessage
			: null;
	}

	/** The positive MTProto channel id behind a Bot-API "-100<id>", a bare "<id>" or a mistaken "-<id>". */
	static bareChannelId(chatId: string): string {
		return chatId.replace(/^-100/, "").replace(/^-/, "");
	}

	/** Builds the channel peer from its id and access hash alone, no entity cache involved. */
	static inputPeerChannel(chatId: string, accessHash: string): Api.InputPeerChannel {
		return new Api.InputPeerChannel({
			channelId: bigInt(TelegramUtils.bareChannelId(chatId)),
			accessHash: bigInt(accessHash),
		});
	}

	/** True for a decimal int64; the regex also keeps out forms bigInt parses loosely ("1e5", usernames). */
	static isAccessHash(value: unknown): value is string {
		if (typeof value !== "string" || !/^-?\d+$/.test(value)) return false;
		const hash = bigInt(value);
		return !hash.lesser(INT64_MIN) && !hash.greater(INT64_MAX);
	}

	/**
	 * The input peer for `peer`: built from the stored access hash when there is one, else from the
	 * entity cache, filled by a bounded dialog walk on a miss.
	 */
	static async resolveInputPeer(
		client: TelegramClient,
		peer: string,
		peerType?: PeerType,
		accessHash?: string,
	): Promise<Api.TypeInputPeer> {
		const bare = TelegramUtils.bareChannelId(peer);
		if (peerType === "chat") return new Api.InputPeerChat({ chatId: bigInt(bare) });
		if (peerType === "channel" && TelegramUtils.isAccessHash(accessHash)) {
			return TelegramUtils.inputPeerChannel(bare, accessHash);
		}
		if (peerType === "user" && TelegramUtils.isAccessHash(accessHash)) {
			return new Api.InputPeerUser({ userId: bigInt(bare), accessHash: bigInt(accessHash) });
		}

		// The library reads a bare positive id as a user, so a channel is looked up by its marked id.
		const key = peerType === "channel" ? `-100${bare}` : peer;
		try {
			return await client.getInputEntity(key);
		} catch {
			for await (const dialog of client.iterDialogs({ limit: DIALOG_WALK_LIMIT })) {
				if (dialog.entity?.id.toString() === bare) break;
			}
			try {
				return await client.getInputEntity(key);
			} catch {
				throw new PeerNotFoundError();
			}
		}
	}

	static hashSession(sessionId: string): string {
		return createHash("sha256").update(sessionId, "utf8").digest("hex");
	}

	static withTimeout<T>(
		promise: Promise<T>,
		ms: number,
		message: string,
	): Promise<T> {
		let timer!: ReturnType<typeof setTimeout>;
		const timeout = new Promise<never>((_, reject) => {
			timer = setTimeout(() => reject(new Error(message)), ms);
		});
		return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
	}

	/**
	 * Returns true when the error represents a Telegram 401 Unauthorized,
	 * which means the session is no longer valid and must be invalidated.
	 */
	static isUnauthorized(error: unknown): boolean {
		return (
			error instanceof Error &&
			"code" in error &&
			(error as Error & { code: unknown }).code === 401
		);
	}

	/**
	 * Returns true when the error means the session credentials are dead and
	 * reconnecting can never succeed: any 401 (AUTH_KEY_UNREGISTERED,
	 * SESSION_REVOKED, USER_DEACTIVATED, SESSION_EXPIRED, …) or
	 * AUTH_KEY_DUPLICATED (406), where the server has already invalidated the
	 * auth key. These are definitive verdicts from Telegram — unlike network
	 * errors, retrying them indefinitely only loops forever.
	 */
	static isCredentialError(error: unknown): boolean {
		if (TelegramUtils.isUnauthorized(error)) return true;
		return (
			error instanceof Error &&
			"errorMessage" in error &&
			(error as Error & { errorMessage: unknown }).errorMessage ===
				"AUTH_KEY_DUPLICATED"
		);
	}

	/**
	 * Downloads the content at `url` and returns a Buffer along with the
	 * filename inferred from the URL path and the MIME type from the
	 * Content-Type response header.
	 */
	static async downloadFromUrl(
		url: string,
		signal?: AbortSignal,
	): Promise<{ buffer: Buffer; filename: string; mimeType: string }> {
		const response = await fetch(url, { signal });

		if (!response.ok) {
			// The query is dropped: a presigned URL carries its signature there,
			// and this message reaches the logs.
			const { origin, pathname } = new URL(url);
			throw new Error(
				`Failed to download file from "${origin}${pathname}": ${response.status} ${response.statusText}`,
			);
		}

		const buffer = Buffer.from(await response.arrayBuffer());
		const filename =
			new URL(url).pathname.split("/").pop() ?? "attachment";
		const mimeType =
			response.headers.get("content-type")?.split(";")[0].trim() ??
			"application/octet-stream";

		return { buffer, filename, mimeType };
	}

	/**
	 * Downloads a file from `url`, uploads it to Telegram via the provided
	 * client, and returns the appropriate `InputMedia` constructor based on
	 * the declared media type. With a `trace`, the fetch is cancelled at its
	 * deadline.
	 */
	static async uploadMedia(
		telegramClient: TelegramClient,
		url: string,
		type: MediaType,
		duration = 0,
		trace?: SendTrace,
		part = "",
	): Promise<Api.TypeInputMedia> {
		const { buffer, filename, mimeType } = trace
			? await trace.step(
					`fetch${part}`,
					() => TelegramUtils.downloadFromUrl(url, trace.signal),
					{ detail: (file) => `bytes=${file.buffer.length}` },
				)
			: await TelegramUtils.downloadFromUrl(url);

		const upload = () =>
			telegramClient.uploadFile({
				file: new CustomFile(filename, buffer.length, "", buffer),
				workers: 1,
			});
		const uploadedFile = trace ? await trace.step(`upload${part}`, upload) : await upload();

		if (type === "photo") {
			return new Api.InputMediaUploadedPhoto({ file: uploadedFile });
		}

		// Voice notes must carry DocumentAttributeAudio with the voice flag —
		// without it Telegram only renders a voice bubble when its server
		// happens to auto-detect a clean Ogg/Opus file, which is unreliable.
		if (type === "voice") {
			return new Api.InputMediaUploadedDocument({
				file: uploadedFile,
				mimeType: "audio/ogg",
				attributes: [
					new Api.DocumentAttributeAudio({ duration, voice: true }),
				],
			});
		}

		const attributes: Api.TypeDocumentAttribute[] =
			type === "video"
				? [new Api.DocumentAttributeVideo({ duration: 0, w: 0, h: 0 })]
				: [new Api.DocumentAttributeFilename({ fileName: filename })];

		return new Api.InputMediaUploadedDocument({
			file: uploadedFile,
			mimeType,
			attributes,
		});
	}

	/**
	 * Generates a unique random ID suitable for Telegram's `randomId` field.
	 * Combines the current timestamp with a random component to avoid collisions.
	 */
	/**
	 * Converts raw JSON entity descriptors into teleproto MessageEntity instances.
	 * Unknown types or entities missing required fields are silently skipped.
	 */
	static async buildEntities(
		raw: RawMessageEntity[] | undefined,
		client?: TelegramClient,
	): Promise<Api.TypeMessageEntity[] | undefined> {
		if (!raw || raw.length === 0) return undefined;

		const mapped: Api.TypeMessageEntity[] = [];
		for (const entry of raw) {
			if (entry.type === "mention" || entry.type === "mentionName") {
				const mention = await buildMentionEntity(entry, client);
				if (mention) mapped.push(mention);
				continue;
			}
			const factory = ENTITY_FACTORIES[entry.type];
			if (!factory) continue;
			const entity = factory(entry);
			if (entity) mapped.push(entity);
		}
		return mapped.length > 0 ? mapped : undefined;
	}

	static randomId() {
		return bigInt(Date.now())
			.multiply(bigInt(1_000))
			.plus(bigInt(Math.floor(Math.random() * 1_000)));
	}

	/**
	 * Picks the largest size `upload.getFile` can serve, falling back to the
	 * largest inline thumbnail. Telegram lists the stripped thumbnail last on
	 * small photos and first on large ones, and getFile cannot serve inline
	 * sizes (it answers FILE_REFERENCE_EXPIRED), so the last entry is unsafe.
	 */
	static pickPhotoSize(photo: Api.Photo): PhotoSizePick | null {
		const remote = largestByArea(
			photo.sizes.filter(
				(s): s is Api.PhotoSize | Api.PhotoSizeProgressive =>
					s instanceof Api.PhotoSize || s instanceof Api.PhotoSizeProgressive,
			),
		);
		if (remote) return { kind: "remote", type: remote.type };

		// A cached size is a full JPEG at real dimensions; a stripped one is a
		// low-resolution blur preview, so it is the last resort.
		const cached = largestByArea(
			photo.sizes.filter(
				(s): s is Api.PhotoCachedSize => s instanceof Api.PhotoCachedSize,
			),
		);
		if (cached) {
			return { kind: "inline", type: cached.type, jpeg: Buffer.from(cached.bytes) };
		}

		const stripped = photo.sizes.find(
			(s): s is Api.PhotoStrippedSize => s instanceof Api.PhotoStrippedSize,
		);
		if (stripped) {
			return {
				kind: "inline",
				type: stripped.type,
				jpeg: strippedPhotoToJpg(Buffer.from(stripped.bytes)),
			};
		}

		return null;
	}

	/**
	 * Resolves a file extension for any document, regardless of type
	 * (zip, txt, docx, etc.).
	 *
	 * The original filename Telegram attaches to the document is the most
	 * reliable source and is preferred. When a document carries no filename,
	 * the extension is looked up from its MIME type via the `mime-types`
	 * database, defaulting to `bin` for unknown types.
	 */
	static inferDocExtension(doc: Api.Document): string {
		for (const attr of doc.attributes) {
			if (attr instanceof Api.DocumentAttributeFilename) {
				const parts = attr.fileName.split(".");
				if (parts.length > 1) {
					return parts[parts.length - 1].toLowerCase();
				}
			}
		}

		return mime.extension(doc.mimeType ?? "") || "bin";
	}

	/**
	 * Classifies a document into a coarse media type used for downstream
	 * attachment metadata.
	 */
	static classifyDocType(doc: Api.Document): "video" | "audio" | "document" {
		const mimeType = doc.mimeType ?? "";
		if (mimeType.startsWith("video/")) return "video";
		if (mimeType.startsWith("audio/")) return "audio";
		return "document";
	}
}
