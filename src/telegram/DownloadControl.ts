import { createHash } from "node:crypto";
import { TelegramClient, errors } from "teleproto";

/** nginx's "client closed request": marks aborts we make ourselves; no live caller ever receives it. */
const CLIENT_CLOSED = 499;

/** The reason for stopping work nobody waits for any more (caller gone, request answered, job settled). */
export function abortedError(message: string): Error & { code: number } {
	return Object.assign(new Error(message), { code: CLIENT_CLOSED });
}

/** A download ran out of time: a request budget, a job cap or a stall. */
export class DownloadTimeoutError extends Error {
	readonly code = 504;
}

/** Telegram holds downloads for this session under a flood wait; rendered as HTTP 429. */
export class FloodWaitDownloadError extends Error {
	readonly code = 429;

	constructor(readonly retryAfter: number) {
		super(`Telegram download is rate limited: FLOOD_WAIT_${retryAfter}`);
	}
}

/** A document above DOWNLOAD_MAX_FILE_BYTES; rendered as HTTP 413 and never downloaded. */
export class FileTooLargeError extends Error {
	readonly code = 413;

	constructor(size: number, limit: number) {
		super(`Document is too large to download: FILE_TOO_LARGE (${size} bytes, limit ${limit} bytes)`);
	}
}

/**
 * Seconds left on the flood wait teleproto's media scheduler holds for downloads
 * on `dcId` (any DC when omitted), 0 when none. The scheduler sleeps through
 * FLOOD_WAIT on file parts instead of throwing, so this is the only place the
 * wait is visible. These are private library fields: any shape change reads as "no wait".
 */
export function schedulerFloodWaitSeconds(
	client: TelegramClient,
	dcId?: number,
	now = Date.now(),
): number {
	try {
		const balances = (client as unknown as { _media?: { _balances?: unknown } })._media
			?._balances;
		if (!(balances instanceof Map)) return 0;
		let until = 0;
		for (const [key, balance] of balances) {
			if (typeof key !== "string" || !key.endsWith(":download")) continue;
			if (dcId !== undefined && key !== `${dcId}:download`) continue;
			const value = (balance as { floodWaitUntil?: unknown } | undefined)?.floodWaitUntil;
			if (typeof value === "number" && Number.isFinite(value)) until = Math.max(until, value);
		}
		const remainingMs = until - now;
		return remainingMs > 0 ? Math.max(1, Math.ceil(remainingMs / 1000)) : 0;
	} catch {
		return 0;
	}
}

/**
 * The flood wait that refuses a new download: the seconds when above the
 * threshold, else 0, since teleproto sleeps through a shorter wait before the first part.
 */
export function floodWaitToReport(seconds: number): number {
	return seconds > downloadSettings().floodWaitThresholdSeconds ? seconds : 0;
}

/**
 * The flood wait to report instead of a timeout of a download started on `dcId`.
 * Any wait on that DC counts: a long one hitting mid-download is slept through
 * until the stall fires, often with only seconds left. Another DC (reached through
 * FILE_MIGRATE, or a sibling's) counts only above the threshold, so a real stall
 * beside a short wait elsewhere stays a timeout.
 */
export function floodWaitBehindTimeout(client: TelegramClient, dcId: number, now = Date.now()): number {
	return Math.max(
		schedulerFloodWaitSeconds(client, dcId, now),
		floodWaitToReport(schedulerFloodWaitSeconds(client, undefined, now)),
	);
}

/** Turns a Telegram flood error (from GetMessages, or a download whose retries ran out) into the 429 form. */
export function asFloodError(error: unknown): unknown {
	if (error instanceof FloodWaitDownloadError) return error;
	if (error instanceof errors.FloodWaitError) {
		return new FloodWaitDownloadError(Math.max(1, Math.ceil(error.seconds || 1)));
	}
	return error;
}

/** Names a session in logs; the session string is the auth key and is never logged. */
export function sessionTag(sessionId: string): string {
	return createHash("sha256").update(sessionId).digest("hex").slice(0, 8);
}

/** Whitespace replaced so a caller-supplied value cannot start a fake log line. */
export function logSafe(value: unknown): string {
	return String(value).replace(/\s/g, "_");
}

/** Error text folded onto one line, so it cannot start a fake log line either. */
export function logText(text: string): string {
	return text.replace(/\s+/g, " ");
}

/**
 * Removes a session string, raw or URL-encoded, from text bound for logs or
 * callers. GetMessages stores files under the session string, so an S3 error
 * can quote it inside an object key or ARN.
 */
export function sessionRedactor(sessionId: string): (text: string) => string {
	if (!sessionId) return (text) => text;
	const encoded = encodeURIComponent(sessionId);
	const variants = [...new Set([sessionId, encoded, encoded.replace(/%2F/gi, "/")])]
		.sort((a, b) => b.length - a.length)
		.map((variant) => variant.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
	const pattern = new RegExp(variants.join("|"), "gi");
	const replacement = `<session ${sessionTag(sessionId)}>`;
	return (text) => text.replace(pattern, replacement);
}

export function envInt(name: string, fallback: number): number {
	const value = parseInt(process.env[name] ?? "", 10);
	return Number.isFinite(value) && value > 0 ? value : fallback;
}

/**
 * Download limits from the environment, read per call. 0, negative or
 * unparsable values fall back to the default; none of them can be disabled.
 */
export function downloadSettings() {
	const stallMs = envInt("DOWNLOAD_JOB_STALL_MS", 30_000);
	return {
		// Under the 60 s proxy limit, so the caller gets this route's 504 rather than the proxy's.
		budgetMs: envInt("DOWNLOAD_ATTACHMENTS_BUDGET_MS", 50_000),
		// Under echo-hub's 570 s job deadline, which itself stays under chat-x-base's 600 s message lock.
		jobMaxMs: envInt("DOWNLOAD_JOB_MAX_MS", 540_000),
		stallMs,
		// The stall clock runs while teleproto sleeps through an accepted wait, so the threshold is
		// capped at half the stall limit: the first part then still has time to arrive.
		floodWaitThresholdSeconds: Math.min(
			envInt("DOWNLOAD_FLOOD_WAIT_THRESHOLD_SECONDS", 10),
			Math.floor(stallMs / 2_000),
		),
		// Four 512 KB parts fill teleproto's starting download window, one per sequential download.
		// Unrelated to the client's maxConcurrentDownloads: 4, which teleproto never reads.
		sessionConcurrency: envInt("DOWNLOAD_JOB_SESSION_CONCURRENCY", 4),
		startGraceMs: envInt("DOWNLOAD_START_GRACE_MS", 2_000),
		// Documents stream to S3 in parts, but a very large one still ties up the session's
		// Telegram bandwidth for minutes.
		maxFileBytes: envInt("DOWNLOAD_MAX_FILE_BYTES", 104_857_600),
	};
}

interface DownloadControlOptions {
	deadlineMs: number;
	deadlineMessage: string;
	/** Abort after this long without progress (a finished step or received bytes); 0 disables. */
	stallMs?: number;
}

/**
 * Abort source shared by every download of one request or job: a deadline, an
 * optional stall timer running from creation and reset by progress(), and manual
 * aborts. On a timeout it reports the flood wait an in-flight download's probe returns instead.
 */
export class DownloadControl {
	private readonly controller = new AbortController();
	private readonly inFlight = new Set<() => number>();
	private readonly deadlineTimer: NodeJS.Timeout;
	private stallTimer: NodeJS.Timeout | undefined;
	private stallPauses = 0;
	private failure: Error | undefined;

	constructor(private readonly options: DownloadControlOptions) {
		this.deadlineTimer = setTimeout(
			() => this.abort(new DownloadTimeoutError(options.deadlineMessage)),
			options.deadlineMs,
		);
		this.deadlineTimer.unref();
		this.armStall();
	}

	get signal(): AbortSignal {
		return this.controller.signal;
	}

	get reason(): Error | undefined {
		return this.failure;
	}

	/** The first reason wins; later calls are ignored. */
	abort(reason: Error): void {
		if (this.failure) return;
		const floodSeconds =
			reason instanceof DownloadTimeoutError
				? Math.max(0, ...[...this.inFlight].map((probe) => probe()))
				: 0;
		this.failure = floodSeconds > 0 ? new FloodWaitDownloadError(floodSeconds) : reason;
		this.clearTimers();
		this.controller.abort(this.failure);
	}

	throwIfAborted(): void {
		if (this.failure) throw this.failure;
	}

	/** True for the reason this control aborted with, unless that reason is a flood wait (a real failure). */
	isOwnAbort(error: unknown): boolean {
		return error === this.failure && !(error instanceof FloodWaitDownloadError);
	}

	/** Registers an in-flight download; the probe reads the flood wait if a timeout hits. */
	track(floodProbe: () => number): () => void {
		this.inFlight.add(floodProbe);
		return () => this.inFlight.delete(floodProbe);
	}

	/** Restarts the stall clock. */
	progress(): void {
		this.armStall();
	}

	/** Runs `work` with the stall clock stopped (time spent queued is not a stall); it restarts afterwards. */
	async withoutStall<T>(work: () => Promise<T>): Promise<T> {
		this.stallPauses++;
		if (this.stallTimer) clearTimeout(this.stallTimer);
		this.stallTimer = undefined;
		try {
			return await work();
		} finally {
			this.stallPauses--;
			this.armStall();
		}
	}

	/** Settles with `work`, or rejects with the abort reason as soon as the control aborts. */
	race<T>(work: Promise<T>): Promise<T> {
		// Work that cannot be cancelled (a pending invoke) may settle after the abort.
		work.catch(() => {});
		return new Promise<T>((resolve, reject) => {
			if (this.failure) return reject(this.failure);
			const onAbort = () => reject(this.failure);
			this.signal.addEventListener("abort", onAbort, { once: true });
			work.then(resolve, reject).finally(() => this.signal.removeEventListener("abort", onAbort));
		});
	}

	private armStall(): void {
		const { stallMs = 0 } = this.options;
		if (stallMs <= 0 || this.failure || this.stallPauses > 0) return;
		if (this.stallTimer) clearTimeout(this.stallTimer);
		this.stallTimer = setTimeout(
			() => this.abort(new DownloadTimeoutError(`Download made no progress for ${stallMs} ms`)),
			stallMs,
		);
		this.stallTimer.unref();
	}

	private clearTimers(): void {
		clearTimeout(this.deadlineTimer);
		if (this.stallTimer) clearTimeout(this.stallTimer);
		this.stallTimer = undefined;
	}
}
