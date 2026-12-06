import { Hashery } from "hashery";
import { Hookified } from "hookified";
import { AutoDiscovery } from "./auto-discovery.js";
import { BroadcastHash } from "./broadcast.js";
import { KetamaHash } from "./ketama.js";
import { ModulaHash } from "./modula.js";
import {
	type CommandOptions,
	createNode,
	MemcacheNode,
	PendingLimitError,
	toPendingLimit,
} from "./node.js";
import {
	type AutoDiscoverOptions,
	type ClusterConfig,
	type DiscoveredNode,
	type ExecuteOptions,
	type HashProvider,
	MemcacheEvents,
	type MemcacheOptions,
	type MemcacheStats,
	type MemcacheTlsOption,
	type RetryBackoffFunction,
	type SASLCredentials,
} from "./types.js";

export {
	type AutoDiscoverOptions,
	type ClusterConfig,
	type DiscoveredNode,
	type ExecuteOptions,
	type HashProvider,
	MemcacheEvents,
	type MemcacheOptions,
	type MemcacheStats,
	type MemcacheTlsOption,
	type RetryBackoffFunction,
	type SASLCredentials,
} from "./types.js";

/**
 * Default backoff function - returns fixed delay
 */
export const defaultRetryBackoff: RetryBackoffFunction = (
	_attempt,
	baseDelay,
) => baseDelay;

/**
 * Exponential backoff function - doubles delay each attempt
 */
export const exponentialRetryBackoff: RetryBackoffFunction = (
	attempt,
	baseDelay,
) => baseDelay * 2 ** attempt;

// Pre-compiled regex for key validation (avoid re-compiling per call)
const KEY_INVALID_CHARS = /[\s\r\n\0]/;

/**
 * Storage commands write a value of at least this many bytes after the
 * command line as its own part. Smaller values are joined to the command
 * string, which costs less for them.
 */
const LARGE_VALUE_BYTES = 64 * 1024;

/**
 * Resolve the user-supplied `hashLargeKey` option into the (enabled, hashery)
 * pair used internally. A boolean value selects/disables the feature with a
 * fresh Hashery; passing a Hashery instance enables the feature and uses that
 * instance verbatim.
 */
/**
 * CJS and ESM load separate Hashery classes, so instanceof fails.
 * Accept an object when it has toHashSync.
 */
function isHashery(value: unknown): value is Hashery {
	return (
		!!value &&
		typeof value === "object" &&
		typeof (value as { toHashSync?: unknown }).toHashSync === "function"
	);
}

function resolveHashLargeKeyOption(value: boolean | Hashery | undefined): {
	enabled: boolean;
	hashery: Hashery;
} {
	if (isHashery(value)) return { enabled: true, hashery: value };
	return { enabled: value === true, hashery: new Hashery() };
}

/**
 * Check if all results match an expected value.
 * Fast-paths single-element arrays to avoid .every() overhead.
 */
function allResultsEqual(results: unknown[], expected: string): boolean {
	if (results.length === 1) return results[0] === expected;
	return results.every((r) => r === expected);
}

/**
 * A command that fails has no result (undefined), so the caller reports a
 * failure, e.g. set() resolves false, instead of rejecting.
 */
const noResult = (): undefined => undefined;
const noResults = (): unknown[] => [undefined];
const toResults = (result: unknown): unknown[] => [result];

export class Memcache extends Hookified {
	private _nodes: Array<MemcacheNode> = [];
	private _timeout: number;
	private _maxPendingCommands: number;
	private _keepAlive: boolean;
	private _keepAliveDelay: number;
	private _hash: HashProvider;
	private _retries: number;
	private _retryDelay: number;
	private _retryBackoff: RetryBackoffFunction;
	private _retryOnlyIdempotent: boolean;
	private _sasl: SASLCredentials | undefined;
	private _tls: MemcacheTlsOption | undefined;
	private _autoDiscovery: AutoDiscovery | undefined;
	private _autoDiscoverOptions: AutoDiscoverOptions | undefined;
	private readonly _lazyConnect: boolean;
	private _maxKeySize: number;
	private _maxValueSize: number;
	private _maxExpiration: number;
	private _hashLargeKey: boolean;
	private _hashery: Hashery;

	constructor(options?: string | MemcacheOptions) {
		super({ throwOnEmptyListeners: false });

		// Handle string parameter as a single node URI
		if (typeof options === "string") {
			this._hash = new KetamaHash();
			this._timeout = 5000;
			this._maxPendingCommands = 0;
			this._keepAlive = true;
			this._keepAliveDelay = 1000;
			this._retries = 0;
			this._retryDelay = 100;
			this._retryBackoff = defaultRetryBackoff;
			this._retryOnlyIdempotent = true;
			this._sasl = undefined;
			this._tls = undefined;
			this._lazyConnect = true;
			this._maxKeySize = 250;
			this._maxValueSize = 1048576;
			this._maxExpiration = 2592000;
			const stringResolved = resolveHashLargeKeyOption(undefined);
			this._hashLargeKey = stringResolved.enabled;
			this._hashery = stringResolved.hashery;
			this.addNode(options);
		} else {
			// Handle MemcacheOptions object
			this._hash = options?.hash ?? new KetamaHash();
			this._timeout = options?.timeout || 5000;
			this._maxPendingCommands = toPendingLimit(options?.maxPendingCommands);
			this._keepAlive = options?.keepAlive !== false;
			this._keepAliveDelay = options?.keepAliveDelay || 1000;
			this._retries = options?.retries ?? 0;
			this._retryDelay = options?.retryDelay ?? 100;
			this._retryBackoff = options?.retryBackoff ?? defaultRetryBackoff;
			this._retryOnlyIdempotent = options?.retryOnlyIdempotent ?? true;
			this._sasl = options?.sasl;
			this._tls = options?.tls;
			this._lazyConnect = options?.lazyConnect ?? true;
			this._maxKeySize = Math.max(
				0,
				Math.floor(
					Number.isFinite(options?.maxKeySize)
						? (options?.maxKeySize as number)
						: 250,
				),
			);
			this._maxValueSize = Math.max(
				0,
				Math.floor(
					Number.isFinite(options?.maxValueSize)
						? (options?.maxValueSize as number)
						: 1048576,
				),
			);
			this._maxExpiration = Math.max(
				0,
				Math.floor(
					Number.isFinite(options?.maxExpiration)
						? (options?.maxExpiration as number)
						: 2592000,
				),
			);
			const optionsResolved = resolveHashLargeKeyOption(options?.hashLargeKey);
			this._hashLargeKey = optionsResolved.enabled;
			this._hashery = optionsResolved.hashery;
			this._autoDiscoverOptions = options?.autoDiscover;

			// Add nodes if provided, otherwise add default node
			const nodeUris = options?.nodes || ["localhost:11211"];
			for (const nodeUri of nodeUris) {
				this.addNode(nodeUri);
			}
		}

		if (!this._lazyConnect) {
			process.nextTick(() => {
				this.connect().catch((error: unknown) => {
					/* v8 ignore next -- @preserve */
					this.emit(MemcacheEvents.ERROR, "connect", error);
				});
			});
		}
	}

	/**
	 * Get the list of nodes
	 * @returns {MemcacheNode[]} Array of MemcacheNode
	 */
	public get nodes(): MemcacheNode[] {
		return this._nodes;
	}

	/**
	 * Get the list of node IDs (e.g., ["localhost:11211", "127.0.0.1:11212"])
	 * @returns {string[]} Array of node ID strings
	 */
	public get nodeIds(): string[] {
		return this._nodes.map((node) => node.id);
	}

	/**
	 * Get the hash provider used for consistent hashing distribution.
	 * @returns {HashProvider} The current hash provider instance
	 * @default KetamaHash
	 *
	 * @example
	 * ```typescript
	 * const client = new Memcache();
	 * const hashProvider = client.hash;
	 * console.log(hashProvider.name); // "ketama"
	 * ```
	 */
	public get hash(): HashProvider {
		return this._hash;
	}

	/**
	 * Set the hash provider used for consistent hashing distribution.
	 * This allows you to customize the hashing strategy for distributing keys across nodes.
	 * @param {HashProvider} hash - The hash provider instance to use
	 *
	 * @example
	 * ```typescript
	 * const client = new Memcache();
	 * const customHashProvider = new KetamaHash();
	 * client.hash = customHashProvider;
	 * ```
	 */
	public set hash(hash: HashProvider) {
		this._hash = hash;
	}

	/**
	 * Get the timeout in milliseconds for opening a connection and for
	 * receiving a response while commands are pending.
	 * @returns {number}
	 * @default 5000
	 */
	public get timeout(): number {
		return this._timeout;
	}

	/**
	 * Set the timeout in milliseconds for opening a connection and for
	 * receiving a response while commands are pending. Applies to existing
	 * nodes and the Auto Discovery connection.
	 * @param {number} value
	 * @default 5000
	 */
	public set timeout(value: number) {
		this._timeout = value;
		// Existing nodes and the Auto Discovery connection use it right away
		for (const node of this._nodes) {
			node.timeout = value;
		}
		if (this._autoDiscovery) {
			this._autoDiscovery.timeout = value;
		}
	}

	/**
	 * Get the most requests each node keeps waiting for a response or for
	 * its connection to open. A request made while a node has that many
	 * fails at once. `0` means no limit.
	 * @returns {number}
	 * @default 0
	 */
	public get maxPendingCommands(): number {
		return this._maxPendingCommands;
	}

	/**
	 * Set the most requests each node keeps waiting for a response or for
	 * its connection to open. Applies to existing nodes. `0`, or anything
	 * below 1 or not finite, means no limit.
	 * @param {number} value
	 * @default 0
	 */
	public set maxPendingCommands(value: number) {
		this._maxPendingCommands = toPendingLimit(value);
		for (const node of this._nodes) {
			node.maxPendingCommands = this._maxPendingCommands;
		}
	}

	/**
	 * Get the maximum allowed key size in UTF-8 bytes.
	 * @returns {number}
	 * @default 250
	 */
	public get maxKeySize(): number {
		return this._maxKeySize;
	}

	/**
	 * Set the maximum allowed key size in UTF-8 bytes. The memcache protocol limit is 250 bytes.
	 * @param {number} value
	 * @default 250
	 */
	public set maxKeySize(value: number) {
		this._maxKeySize = Math.max(
			0,
			Math.floor(Number.isFinite(value) ? value : 0),
		);
	}

	/**
	 * Return true if the client hashes keys larger than `maxKeySize` with `hashery`.
	 * Return false if oversized keys throw an error.
	 * @returns {boolean}
	 * @default false
	 */
	public get hashLargeKey(): boolean {
		return this._hashLargeKey;
	}

	/**
	 * Enable or disable hashing of keys that exceed `maxKeySize`.
	 * When true, oversized keys are deterministically hashed before validation
	 * using the configured `hashery` instance. When false, oversized keys throw
	 * a validation error. To change the algorithm or providers, mutate or
	 * replace the `hashery` property instead.
	 * @param {boolean} value
	 * @default false
	 */
	public set hashLargeKey(value: boolean) {
		this._hashLargeKey = value;
	}

	/**
	 * The `Hashery` instance used to hash oversized keys when `hashLargeKey`
	 * is enabled. Always returns an instance, even when hashing is disabled,
	 * so callers can pre-configure it (e.g. set `defaultAlgorithmSync` or
	 * register custom providers) before flipping `hashLargeKey` on.
	 * @returns {Hashery}
	 */
	public get hashery(): Hashery {
		return this._hashery;
	}

	/**
	 * Replace the `Hashery` instance used to hash oversized keys.
	 * @param {Hashery} value
	 */
	public set hashery(value: Hashery) {
		this._hashery = value;
	}

	/**
	 * Get the maximum allowed value size (in bytes).
	 * @returns {number}
	 * @default 1048576
	 */
	public get maxValueSize(): number {
		return this._maxValueSize;
	}

	/**
	 * Set the maximum allowed value size (in bytes). Memcached default max is 1048576 (1 MiB).
	 * @param {number} value
	 * @default 1048576
	 */
	public set maxValueSize(value: number) {
		this._maxValueSize = Math.max(
			0,
			Math.floor(Number.isFinite(value) ? value : 0),
		);
	}

	/**
	 * Get the maximum allowed expiration time (in seconds).
	 * @returns {number}
	 * @default 2592000
	 */
	public get maxExpiration(): number {
		return this._maxExpiration;
	}

	/**
	 * Set the maximum allowed expiration time (in seconds). Memcached treats values
	 * greater than 2592000 (30 days) as absolute Unix timestamps. `0` (no expiration)
	 * is always allowed regardless of this limit.
	 * @param {number} value
	 * @default 2592000
	 */
	public set maxExpiration(value: number) {
		this._maxExpiration = Math.max(
			0,
			Math.floor(Number.isFinite(value) ? value : 0),
		);
	}

	/**
	 * Get the keepAlive setting for the Memcache connection.
	 * @returns {boolean}
	 * @default true
	 */
	public get keepAlive(): boolean {
		return this._keepAlive;
	}

	/**
	 * Set the keepAlive setting for the Memcache connection.
	 * Updates all existing nodes with the new value.
	 * Note: To apply the new value, you need to call reconnect() on the nodes.
	 * @param {boolean} value
	 * @default true
	 */
	public set keepAlive(value: boolean) {
		this._keepAlive = value;
		// Update all existing nodes
		this.updateNodes();
	}

	/**
	 * Get the delay before the connection is kept alive.
	 * @returns {number}
	 * @default 1000
	 */
	public get keepAliveDelay(): number {
		return this._keepAliveDelay;
	}

	/**
	 * Set the delay before the connection is kept alive.
	 * Updates all existing nodes with the new value.
	 * Note: To apply the new value, you need to call reconnect() on the nodes.
	 * @param {number} value
	 * @default 1000
	 */
	public set keepAliveDelay(value: number) {
		this._keepAliveDelay = value;
		// Update all existing nodes
		this.updateNodes();
	}

	/**
	 * Get the number of retry attempts for failed commands.
	 * @returns {number}
	 * @default 0
	 */
	public get retries(): number {
		return this._retries;
	}

	/**
	 * Set the number of retry attempts for failed commands.
	 * Set to 0 to disable retries.
	 * @param {number} value
	 * @default 0
	 */
	public set retries(value: number) {
		this._retries = Math.max(0, Math.floor(Number.isFinite(value) ? value : 0));
	}

	/**
	 * Get the base delay in milliseconds between retry attempts.
	 * @returns {number}
	 * @default 100
	 */
	public get retryDelay(): number {
		return this._retryDelay;
	}

	/**
	 * Set the base delay in milliseconds between retry attempts.
	 * @param {number} value
	 * @default 100
	 */
	public set retryDelay(value: number) {
		this._retryDelay = Math.max(0, value);
	}

	/**
	 * Get the backoff function for retry delays.
	 * @returns {RetryBackoffFunction}
	 * @default defaultRetryBackoff
	 */
	public get retryBackoff(): RetryBackoffFunction {
		return this._retryBackoff;
	}

	/**
	 * Set the backoff function for retry delays.
	 * @param {RetryBackoffFunction} value
	 * @default defaultRetryBackoff
	 */
	public set retryBackoff(value: RetryBackoffFunction) {
		this._retryBackoff = value;
	}

	/**
	 * Get whether retries are restricted to idempotent commands only.
	 * @returns {boolean}
	 * @default true
	 */
	public get retryOnlyIdempotent(): boolean {
		return this._retryOnlyIdempotent;
	}

	/**
	 * Set whether retries are restricted to idempotent commands only.
	 * When true (default), retries only occur for commands explicitly marked
	 * as idempotent via ExecuteOptions. This prevents accidental double-execution
	 * of non-idempotent operations like incr, decr, append, etc.
	 * @param {boolean} value
	 * @default true
	 */
	public set retryOnlyIdempotent(value: boolean) {
		this._retryOnlyIdempotent = value;
	}

	/**
	 * Whether nodes defer connecting until the first command is executed.
	 * @returns {boolean}
	 * @default true
	 */
	public get lazyConnect(): boolean {
		return this._lazyConnect;
	}

	/**
	 * Get an array of all MemcacheNode instances
	 * @returns {MemcacheNode[]}
	 */
	public getNodes(): MemcacheNode[] {
		return [...this._nodes];
	}

	/**
	 * Get a specific node by its ID
	 * @param {string} id - The node ID (e.g., "localhost:11211")
	 * @returns {MemcacheNode | undefined}
	 */
	public getNode(id: string): MemcacheNode | undefined {
		return this._nodes.find((n) => n.id === id);
	}

	/**
	 * Add a new node to the cluster
	 * @param {string | MemcacheNode} uri - Node URI (e.g., "localhost:11212") or a MemcacheNode instance
	 * @param {number} weight - Optional weight for consistent hashing (only used for string URIs)
	 */
	public async addNode(
		uri: string | MemcacheNode,
		weight?: number,
	): Promise<void> {
		let node: MemcacheNode;
		let nodeKey: string;

		if (typeof uri === "string") {
			// Handle string URI
			const { host, port, secure } = this.parseUri(uri);
			nodeKey = port === 0 ? host : `${host}:${port}`;

			if (this._nodes.some((n) => n.id === nodeKey)) {
				throw new Error(`Node ${nodeKey} already exists`);
			}

			// Create and connect node. A memcaches:// URI enables TLS for the
			// node even when the client-level `tls` option is not set.
			node = new MemcacheNode(host, port, {
				timeout: this._timeout,
				maxPendingCommands: this._maxPendingCommands,
				keepAlive: this._keepAlive,
				keepAliveDelay: this._keepAliveDelay,
				weight,
				sasl: this._sasl,
				tls: secure ? this._tls || true : this._tls,
			});
		} else {
			// Handle MemcacheNode instance
			node = uri;
			nodeKey = node.id;

			if (this._nodes.some((n) => n.id === nodeKey)) {
				throw new Error(`Node ${nodeKey} already exists`);
			}
		}

		this.forwardNodeEvents(node);
		this._nodes.push(node);

		this._hash.addNode(node);
	}

	/**
	 * Remove a node from the cluster
	 * @param {string} uri - Node URI (e.g., "localhost:11212")
	 */
	public async removeNode(uri: string): Promise<void> {
		const { host, port } = this.parseUri(uri);
		const nodeKey = port === 0 ? host : `${host}:${port}`;

		const node = this._nodes.find((n) => n.id === nodeKey);
		if (!node) return;

		// Disconnect and remove
		await node.disconnect();
		this._nodes = this._nodes.filter((n) => n.id !== nodeKey);
		this._hash.removeNode(node.id);
	}

	/**
	 * Parse a URI string into host and port.
	 * Supports multiple formats:
	 * - Simple: "localhost:11211" or "localhost"
	 * - Protocol: "memcache://localhost:11211", "memcached://localhost:11211", "tcp://localhost:11211"
	 * - TLS: "memcaches://localhost:11211" (sets `secure: true`, enabling TLS for the node)
	 * - IPv6: "[::1]:11211" or "memcache://[2001:db8::1]:11212"
	 * - Unix socket: "/var/run/memcached.sock" or "unix:///var/run/memcached.sock"
	 *
	 * @param {string} uri - URI string
	 * @returns {{ host: string; port: number; secure?: boolean }} Object containing host and port (port is 0 for Unix sockets); `secure` is true for memcaches:// URIs
	 * @throws {Error} If URI format is invalid
	 */
	public parseUri(uri: string): {
		host: string;
		port: number;
		secure?: boolean;
	} {
		// Handle Unix domain sockets
		if (uri.startsWith("unix://")) {
			return { host: uri.slice(7), port: 0 };
		}
		if (uri.startsWith("/")) {
			return { host: uri, port: 0 };
		}

		// Remove protocol if present
		let cleanUri = uri;
		let secure: true | undefined;
		if (uri.includes("://")) {
			const protocolParts = uri.split("://");
			const protocol = protocolParts[0];
			if (!["memcache", "memcached", "memcaches", "tcp"].includes(protocol)) {
				throw new Error(
					`Invalid protocol '${protocol}'. Supported protocols: memcache://, memcached://, memcaches://, tcp://, unix://`,
				);
			}
			if (protocol === "memcaches") {
				secure = true;
			}
			cleanUri = protocolParts[1];
		}

		// Unix path after a scheme, e.g. memcaches:///var/run/memcached.sock
		if (cleanUri.startsWith("/")) {
			return secure
				? { host: cleanUri, port: 0, secure }
				: { host: cleanUri, port: 0 };
		}

		// Handle IPv6 addresses with brackets [::1]:11211
		if (cleanUri.startsWith("[")) {
			const bracketEnd = cleanUri.indexOf("]");
			if (bracketEnd === -1) {
				throw new Error("Invalid IPv6 format: missing closing bracket");
			}

			const host = cleanUri.slice(1, bracketEnd);
			if (!host) {
				throw new Error("Invalid URI format: host is required");
			}

			// Check if there's a port after the bracket
			const remainder = cleanUri.slice(bracketEnd + 1);
			if (remainder === "") {
				return { host, port: 11211, secure };
			}
			if (!remainder.startsWith(":")) {
				throw new Error("Invalid IPv6 format: expected ':' after bracket");
			}

			const portStr = remainder.slice(1);
			const port = Number.parseInt(portStr, 10);
			if (Number.isNaN(port) || port <= 0 || port > 65535) {
				throw new Error("Invalid port number");
			}

			return { host, port, secure };
		}

		// Parse host and port for regular format
		const parts = cleanUri.split(":");
		if (parts.length === 0 || parts.length > 2) {
			throw new Error("Invalid URI format");
		}

		const host = parts[0];
		if (!host) {
			throw new Error("Invalid URI format: host is required");
		}

		const port = parts.length === 2 ? Number.parseInt(parts[1], 10) : 11211;
		if (Number.isNaN(port) || port < 0 || port > 65535) {
			throw new Error("Invalid port number");
		}

		// Port 0 is only valid for Unix sockets (already handled above)
		if (port === 0) {
			throw new Error("Invalid port number");
		}

		return { host, port, secure };
	}

	/**
	 * Connect to all Memcache servers or a specific node.
	 * @param {string} nodeId - Optional node ID to connect to (e.g., "localhost:11211")
	 * @returns {Promise<void>}
	 */
	public async connect(nodeId?: string): Promise<void> {
		if (nodeId) {
			const node = this._nodes.find((n) => n.id === nodeId);
			/* v8 ignore next -- @preserve */
			if (!node) throw new Error(`Node ${nodeId} not found`);
			/* v8 ignore next -- @preserve */
			await node.connect();
			/* v8 ignore next -- @preserve */
			return;
		}

		// Connect to all nodes
		await Promise.all(this._nodes.map((node) => node.connect()));

		// Start auto discovery if enabled
		if (this._autoDiscoverOptions?.enabled && !this._autoDiscovery) {
			await this.startAutoDiscovery();
		}
	}

	/**
	 * Get a value from the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * queries all nodes and returns the first successful result.
	 * @param {string} key
	 * @returns {Promise<string | undefined>}
	 */
	public async get(key: string): Promise<string | undefined> {
		const hasHooks = this._hasHooks;
		if (hasHooks) {
			await this.beforeHook("get", { key });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const commandOptions = {
			isMultiline: true,
			requestedKeys: [resolvedKey],
		};

		let value: string | undefined;

		// Primary-first strategy: try nodes sequentially, fall back on failure
		for (const node of nodes) {
			try {
				const result = await node.command(`get ${resolvedKey}`, commandOptions);

				if (result?.values && result.values.length > 0) {
					value = result.values[0];
					break;
				}
			} catch {
				// Try next node
			}
		}

		if (hasHooks) {
			await this.afterHook("get", { key, value });
		}

		return value;
	}

	/**
	 * Get multiple values from the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * queries all replica nodes and returns the first successful result for each key.
	 * @param keys {string[]}
	 * @returns {Promise<Map<string, string>>}
	 */
	public async gets(keys: string[]): Promise<Map<string, string>> {
		if (this._hasHooks) {
			await this.beforeHook("gets", { keys });
		}

		// Resolve and validate all keys. A single resolved key can map back to
		// multiple original input keys when distinct inputs collide on djb2 (or
		// when the caller passes duplicates), so track originals as an array.
		const originalsByResolved = new Map<string, string[]>();
		for (const inputKey of keys) {
			const resolved = this.resolveKey(inputKey);
			this.validateKey(resolved);
			let originals = originalsByResolved.get(resolved);
			if (!originals) {
				originals = [];
				originalsByResolved.set(resolved, originals);
			}
			originals.push(inputKey);
		}

		// Group unique resolved keys by primary node (first node returned by hash provider)
		const keysByNode = new Map<MemcacheNode, string[]>();
		const keyToReplicas = new Map<string, MemcacheNode[]>();

		for (const resolvedKey of originalsByResolved.keys()) {
			const nodes = this._hash.getNodesByKey(resolvedKey);
			/* v8 ignore next 4 -- @preserve */
			if (nodes.length === 0) {
				// biome-ignore lint/style/noNonNullAssertion: resolvedKey is always in originalsByResolved
				const firstOriginal = originalsByResolved.get(resolvedKey)![0];
				throw new Error(`No node available for key: ${firstOriginal}`);
			}

			// Route to primary node (first in list)
			const primary = nodes[0];
			if (!keysByNode.has(primary)) {
				keysByNode.set(primary, []);
			}
			// biome-ignore lint/style/noNonNullAssertion: we just set it
			keysByNode.get(primary)!.push(resolvedKey);

			// Track replicas for fallback
			if (nodes.length > 1) {
				keyToReplicas.set(resolvedKey, nodes.slice(1));
			}
		}

		// Query primary nodes in parallel
		const map = new Map<string, string>();
		const missingResolvedKeys: string[] = [];

		const promises = Array.from(keysByNode.entries()).map(
			async ([node, nodeKeys]) => {
				try {
					if (!node.isConnected()) await node.connectForRequest();

					const keysStr = nodeKeys.join(" ");
					const result = await node.command(`get ${keysStr}`, {
						isMultiline: true,
						requestedKeys: nodeKeys,
					});

					return { nodeKeys, result };
				} catch {
					/* v8 ignore next -- @preserve */
					return { nodeKeys, result: undefined };
				}
			},
		);

		const results = await Promise.all(promises);

		// Collect results (keyed by every original input key) and track misses for fallback
		for (const { nodeKeys, result } of results) {
			if (result?.foundKeys && result.values) {
				for (let i = 0; i < result.foundKeys.length; i++) {
					const foundResolved = result.foundKeys[i];
					// biome-ignore lint/style/noNonNullAssertion: foundResolved was in resolvedKeys we sent
					const originals = originalsByResolved.get(foundResolved)!;
					for (const original of originals) {
						map.set(original, result.values[i]);
					}
				}
			}

			// Find keys that failed or weren't found. All originals for a given
			// resolved key are set together, so checking the first is sufficient.
			for (const resolvedKey of nodeKeys) {
				// biome-ignore lint/style/noNonNullAssertion: nodeKeys are unique resolved keys
				const firstOriginal = originalsByResolved.get(resolvedKey)![0];
				if (!map.has(firstOriginal) && keyToReplicas.has(resolvedKey)) {
					missingResolvedKeys.push(resolvedKey);
				}
			}
		}

		// Fallback to replicas for missing keys (primary-first strategy)
		for (const resolvedKey of missingResolvedKeys) {
			const replicas = keyToReplicas.get(resolvedKey);
			/* v8 ignore next -- @preserve */
			if (!replicas) continue;

			for (const replica of replicas) {
				try {
					/* v8 ignore next -- @preserve */
					if (!replica.isConnected()) await replica.connectForRequest();

					const result = await replica.command(`get ${resolvedKey}`, {
						isMultiline: true,
						requestedKeys: [resolvedKey],
					});

					if (result?.values && result.values.length > 0) {
						// biome-ignore lint/style/noNonNullAssertion: resolvedKey is always in originalsByResolved
						const originals = originalsByResolved.get(resolvedKey)!;
						for (const original of originals) {
							map.set(original, result.values[0]);
						}
						break;
					}
				} catch {
					// Try next replica
				}
			}
		}

		if (this._hasHooks) {
			await this.afterHook("gets", { keys, values: map });
		}

		return map;
	}

	/**
	 * Check-And-Set: Store a value only if it hasn't been modified since last fetch.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @param casToken {string}
	 * @param exptime {number}
	 * @param flags {number}
	 * @returns {Promise<boolean>}
	 */
	public async cas(
		key: string,
		value: string,
		casToken: string,
		exptime: number = 0,
		flags: number = 0,
	): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("cas", { key, value, casToken, exptime, flags });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const sanitizedExptime = this.validateExpiration(exptime);
		const valueStr = String(value);
		const bytes = this.validateValue(valueStr);
		const line = `cas ${resolvedKey} ${flags} ${sanitizedExptime} ${bytes} ${casToken}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, valueStr, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (this._hasHooks) {
			await this.afterHook("cas", {
				key,
				value,
				casToken,
				exptime,
				flags,
				success,
			});
		}

		return success;
	}

	/**
	 * Set a value in the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @param exptime {number}
	 * @param flags {number}
	 * @returns {Promise<boolean>}
	 */
	public async set(
		key: string,
		value: string,
		exptime: number = 0,
		flags: number = 0,
	): Promise<boolean> {
		const hasHooks = this._hasHooks;
		if (hasHooks) {
			await this.beforeHook("set", { key, value, exptime, flags });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const sanitizedExptime = this.validateExpiration(exptime);
		const bytes = this.validateValue(value);
		const line = `set ${resolvedKey} ${flags} ${sanitizedExptime} ${bytes}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, value, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (hasHooks) {
			await this.afterHook("set", { key, value, exptime, flags, success });
		}

		return success;
	}

	/**
	 * Add a value to the Memcache server (only if key doesn't exist).
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @param exptime {number}
	 * @param flags {number}
	 * @returns {Promise<boolean>}
	 */
	public async add(
		key: string,
		value: string,
		exptime: number = 0,
		flags: number = 0,
	): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("add", { key, value, exptime, flags });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const sanitizedExptime = this.validateExpiration(exptime);
		const valueStr = String(value);
		const bytes = this.validateValue(valueStr);
		const line = `add ${resolvedKey} ${flags} ${sanitizedExptime} ${bytes}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, valueStr, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (this._hasHooks) {
			await this.afterHook("add", { key, value, exptime, flags, success });
		}

		return success;
	}

	/**
	 * Replace a value in the Memcache server (only if key exists).
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @param exptime {number}
	 * @param flags {number}
	 * @returns {Promise<boolean>}
	 */
	public async replace(
		key: string,
		value: string,
		exptime: number = 0,
		flags: number = 0,
	): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("replace", { key, value, exptime, flags });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const sanitizedExptime = this.validateExpiration(exptime);
		const valueStr = String(value);
		const bytes = this.validateValue(valueStr);
		const line = `replace ${resolvedKey} ${flags} ${sanitizedExptime} ${bytes}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, valueStr, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (this._hasHooks) {
			await this.afterHook("replace", { key, value, exptime, flags, success });
		}

		return success;
	}

	/**
	 * Append a value to an existing key in the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @returns {Promise<boolean>}
	 */
	public async append(key: string, value: string): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("append", { key, value });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const valueStr = String(value);
		const bytes = this.validateValue(valueStr);
		const line = `append ${resolvedKey} 0 0 ${bytes}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, valueStr, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (this._hasHooks) {
			await this.afterHook("append", { key, value, success });
		}

		return success;
	}

	/**
	 * Prepend a value to an existing key in the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param value {string}
	 * @returns {Promise<boolean>}
	 */
	public async prepend(key: string, value: string): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("prepend", { key, value });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const valueStr = String(value);
		const bytes = this.validateValue(valueStr);
		const line = `prepend ${resolvedKey} 0 0 ${bytes}`;

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.store(line, valueStr, bytes, nodes);
		const success = allResultsEqual(results, "STORED");

		if (this._hasHooks) {
			await this.afterHook("prepend", { key, value, success });
		}

		return success;
	}

	/**
	 * Delete a value from the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @returns {Promise<boolean>}
	 */
	public async delete(key: string): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("delete", { key });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.execute(`delete ${resolvedKey}`, nodes);
		const success = allResultsEqual(results, "DELETED");

		if (this._hasHooks) {
			await this.afterHook("delete", { key, success });
		}

		return success;
	}

	/**
	 * Increment a value in the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns the first successful result.
	 * @param key {string}
	 * @param value {number}
	 * @returns {Promise<number | undefined>}
	 */
	public async incr(
		key: string,
		value: number = 1,
	): Promise<number | undefined> {
		if (this._hasHooks) {
			await this.beforeHook("incr", { key, value });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.execute(`incr ${resolvedKey} ${value}`, nodes);
		const newValue = results.find((v) => typeof v === "number") as
			| number
			| undefined;

		if (this._hasHooks) {
			await this.afterHook("incr", { key, value, newValue });
		}

		return newValue;
	}

	/**
	 * Decrement a value in the Memcache server.
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns the first successful result.
	 * @param key {string}
	 * @param value {number}
	 * @returns {Promise<number | undefined>}
	 */
	public async decr(
		key: string,
		value: number = 1,
	): Promise<number | undefined> {
		if (this._hasHooks) {
			await this.beforeHook("decr", { key, value });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.execute(`decr ${resolvedKey} ${value}`, nodes);
		const newValue = results.find((v) => typeof v === "number") as
			| number
			| undefined;

		if (this._hasHooks) {
			await this.afterHook("decr", { key, value, newValue });
		}

		return newValue;
	}

	/**
	 * Touch a value in the Memcache server (update expiration time).
	 * When multiple nodes are returned by the hash provider (for replication),
	 * executes on all nodes and returns true only if all succeed.
	 * @param key {string}
	 * @param exptime {number}
	 * @returns {Promise<boolean>}
	 */
	public async touch(key: string, exptime: number): Promise<boolean> {
		if (this._hasHooks) {
			await this.beforeHook("touch", { key, exptime });
		}

		const resolvedKey = this.resolveKey(key);
		this.validateKey(resolvedKey);
		const sanitizedExptime = this.validateExpiration(exptime);

		const nodes =
			this.connectedNodesByKey(resolvedKey) ??
			(await this.connectNodesByKey(resolvedKey, key));
		const results = await this.execute(
			`touch ${resolvedKey} ${sanitizedExptime}`,
			nodes,
		);
		const success = allResultsEqual(results, "TOUCHED");

		if (this._hasHooks) {
			await this.afterHook("touch", { key, exptime, success });
		}

		return success;
	}

	/**
	 * Flush all values from all Memcache servers.
	 * @param delay {number}
	 * @returns {Promise<boolean>}
	 */
	public async flush(delay?: number): Promise<boolean> {
		let command = "flush_all";

		// If a delay is specified, use the delayed flush command
		if (delay !== undefined) {
			command += ` ${delay}`;
		}

		// Execute on ALL nodes
		const results = await Promise.all(
			this._nodes.map(async (node) => {
				/* v8 ignore next -- @preserve */
				if (!node.isConnected()) {
					await node.connectForRequest();
				}
				return node.command(command);
			}),
		);

		// All must return OK
		return allResultsEqual(results, "OK");
	}

	/**
	 * Get statistics from all Memcache servers.
	 * @param type {string}
	 * @returns {Promise<Map<string, MemcacheStats>>}
	 */
	public async stats(type?: string): Promise<Map<string, MemcacheStats>> {
		const command = type ? `stats ${type}` : "stats";

		// Get stats from ALL nodes
		const results = new Map<string, MemcacheStats>();

		await Promise.all(
			/* v8 ignore next -- @preserve */
			this._nodes.map(async (node) => {
				if (!node.isConnected()) {
					await node.connectForRequest();
				}

				const stats = await node.command(command, { isStats: true });
				results.set(node.id, stats as MemcacheStats);
			}),
		);

		return results;
	}

	/**
	 * Get the Memcache server version from all nodes.
	 * @returns {Promise<Map<string, string>>} Map of node IDs to version strings
	 */
	public async version(): Promise<Map<string, string>> {
		// Get version from all nodes
		const results = new Map<string, string>();

		await Promise.all(
			/* v8 ignore next -- @preserve */
			this._nodes.map(async (node) => {
				if (!node.isConnected()) {
					await node.connectForRequest();
				}

				const version = await node.command("version");
				results.set(node.id, version);
			}),
		);

		return results;
	}

	/**
	 * Quit all connections gracefully.
	 * @returns {Promise<void>}
	 */
	public async quit(): Promise<void> {
		if (this._autoDiscovery) {
			await this._autoDiscovery.stop();
			this._autoDiscovery = undefined;
		}

		await Promise.all(
			this._nodes.map(async (node) => {
				if (node.isConnected()) {
					await node.quit();
				}
			}),
		);
	}

	/**
	 * Disconnect all connections.
	 * @returns {Promise<void>}
	 */
	public async disconnect(): Promise<void> {
		if (this._autoDiscovery) {
			await this._autoDiscovery.stop();
			this._autoDiscovery = undefined;
		}

		await Promise.all(this._nodes.map((node) => node.disconnect()));
	}

	/**
	 * Reconnect all nodes by disconnecting and connecting them again.
	 * @returns {Promise<void>}
	 */
	public async reconnect(): Promise<void> {
		await Promise.all(this._nodes.map((node) => node.reconnect()));
	}

	/**
	 * Check if any node is connected to a Memcache server.
	 * @returns {boolean}
	 */
	public isConnected(): boolean {
		return this._nodes.some((node) => node.isConnected());
	}

	/**
	 * Get the nodes for a given key using consistent hashing, with lazy connection.
	 * This method will automatically connect to the nodes if they're not already connected.
	 * When `hashLargeKey` is true, this method resolves the key before node lookup.
	 * Returns an array to support replication strategies.
	 * @param {string} key - The cache key
	 * @returns {Promise<Array<MemcacheNode>>} The nodes responsible for this key
	 * @throws {Error} If no nodes are available for the key, or if a node's
	 * connection is being opened and `maxPendingCommands` requests already
	 * wait for it
	 */
	public async getNodesByKey(key: string): Promise<Array<MemcacheNode>> {
		return this.connectNodesByKey(this.resolveKey(key), key);
	}

	/**
	 * Execute a command on the specified nodes with retry support.
	 * @param {string} command - The memcache command string to execute
	 * @param {MemcacheNode[]} nodes - Array of MemcacheNode instances to execute on
	 * @param {ExecuteOptions} options - Optional execution options including retry overrides
	 * @returns {Promise<unknown[]>} Promise resolving to array of results from each node
	 */
	public execute(
		command: string,
		nodes: MemcacheNode[],
		options?: ExecuteOptions,
	): Promise<unknown[]> {
		const configuredRetries = options?.retries ?? this._retries;
		const commandOptions = options?.commandOptions;

		// Determine effective max retries based on idempotent flag
		// If retryOnlyIdempotent is true (default), only retry if idempotent is explicitly true
		// This prevents accidental double-execution of non-idempotent operations
		const isIdempotent = options?.idempotent === true;
		const maxRetries =
			this._retryOnlyIdempotent && !isIdempotent ? 0 : configuredRetries;

		// Fast path: no retries (the default). Each command's promise gets one
		// handler, with no async function around it; a failure gives undefined
		if (maxRetries === 0) {
			// Single node (common case): no map or Promise.all
			if (nodes.length === 1) {
				return nodes[0]
					.command(command, commandOptions)
					.then(toResults, noResults);
			}

			return Promise.all(
				nodes.map((node) =>
					node.command(command, commandOptions).catch(noResult),
				),
			);
		}

		const retryDelay = options?.retryDelay ?? this._retryDelay;
		const retryBackoff = options?.retryBackoff ?? this._retryBackoff;
		return Promise.all(
			nodes.map((node) =>
				this.executeWithRetry(
					node,
					command,
					commandOptions,
					maxRetries,
					retryDelay,
					retryBackoff,
				),
			),
		);
	}

	/**
	 * Resolve a key for the memcache server.
	 * If `hashLargeKey` is true and the UTF-8 byte length exceeds `maxKeySize`,
	 * this method returns a digest from `hashery` (djb2 by default).
	 * Otherwise, this method returns the original key.
	 * @param {string} key - The original cache key
	 * @returns {string} The key to send to memcache (possibly hashed)
	 *
	 * @example
	 * ```typescript
	 * const client = new Memcache({ hashLargeKey: true });
	 * client.resolveKey("a".repeat(300)); // returns 8-char djb2 hex digest
	 * client.resolveKey("short-key");      // returns "short-key"
	 * ```
	 */
	public resolveKey(key: string): string {
		if (this._hashLargeKey && this.exceedsMaxKeySize(key)) {
			return this._hashery.toHashSync(key);
		}
		return key;
	}

	/**
	 * Validates a Memcache key according to protocol requirements.
	 * @param {string} key - The key to validate
	 * @throws {Error} If the key is empty, exceeds `maxKeySize` characters or UTF-8 bytes, or contains invalid characters
	 *
	 * @example
	 * ```typescript
	 * client.validateKey("valid-key"); // OK
	 * client.validateKey(""); // Throws: Key cannot be empty
	 * client.validateKey("a".repeat(251)); // Throws: Key length cannot exceed 250 characters
	 * client.validateKey("key with spaces"); // Throws: Key cannot contain spaces, newlines, or null characters
	 * ```
	 */
	public validateKey(key: string): void {
		if (!key || key.length === 0) {
			throw new Error("Key cannot be empty");
		}
		if (key.length > this._maxKeySize) {
			throw new Error(
				`Key length cannot exceed ${this._maxKeySize} characters`,
			);
		}
		if (this.exceedsMaxKeySize(key)) {
			throw new Error(`Key length cannot exceed ${this._maxKeySize} bytes`);
		}
		if (KEY_INVALID_CHARS.test(key)) {
			throw new Error(
				"Key cannot contain spaces, newlines, or null characters",
			);
		}
	}

	/**
	 * Validates the size of a Memcache value against `maxValueSize`.
	 * Performs an O(1) character-length pre-check before calling
	 * `Buffer.byteLength`, since UTF-8 byte length is always >= character length.
	 * @param {string} value - The value to validate
	 * @returns {number} The encoded byte length of the value
	 * @throws {Error} If the value exceeds `maxValueSize` bytes
	 *
	 * @example
	 * ```typescript
	 * const bytes = client.validateValue("hello"); // returns 5
	 * client.validateValue("a".repeat(2_000_000)); // Throws: Value size cannot exceed 1048576 bytes
	 * ```
	 */
	public validateValue(value: string): number {
		if (value.length > this._maxValueSize) {
			throw new Error(`Value size cannot exceed ${this._maxValueSize} bytes`);
		}
		const bytes = Buffer.byteLength(value);
		if (bytes > this._maxValueSize) {
			throw new Error(`Value size cannot exceed ${this._maxValueSize} bytes`);
		}
		return bytes;
	}

	/**
	 * Validates a Memcache expiration time against `maxExpiration` and returns a
	 * sanitized integer value suitable for the wire protocol. Non-finite inputs
	 * (e.g. NaN) and negative values are coerced to `0` (no expiration);
	 * fractional values are floored. `0` is always allowed; any sanitized value
	 * exceeding the limit throws.
	 * @param {number} exptime - The expiration time in seconds
	 * @returns {number} The sanitized expiration time in seconds
	 * @throws {Error} If the sanitized expiration exceeds `maxExpiration` seconds
	 *
	 * @example
	 * ```typescript
	 * client.validateExpiration(60); // returns 60
	 * client.validateExpiration(0); // returns 0 (no expiration)
	 * client.validateExpiration(1.9); // returns 1
	 * client.validateExpiration(Number.NaN); // returns 0
	 * client.validateExpiration(2592001); // Throws: Expiration cannot exceed 2592000 seconds
	 * ```
	 */
	public validateExpiration(exptime: number): number {
		const sanitized = Math.floor(
			Number.isFinite(exptime) ? Math.max(0, exptime) : 0,
		);
		if (sanitized !== 0 && sanitized > this._maxExpiration) {
			throw new Error(
				`Expiration cannot exceed ${this._maxExpiration} seconds`,
			);
		}
		return sanitized;
	}

	// Private methods

	/**
	 * Fast check for whether any hooks are registered.
	 * Avoids the overhead of async beforeHook/afterHook calls when no hooks exist.
	 */
	private get _hasHooks(): boolean {
		return this.hooks.size > 0;
	}

	/**
	 * Sleep utility for retry delays.
	 * @param {number} ms - Milliseconds to sleep
	 * @returns {Promise<void>}
	 */
	private sleep(ms: number): Promise<void> {
		return new Promise((resolve) => setTimeout(resolve, ms));
	}

	/**
	 * Return true when the UTF-8 byte length of `key` exceeds `maxKeySize`.
	 * Each UTF-16 code unit encodes to 1 to 3 UTF-8 bytes.
	 * Check the length bounds before `Buffer.byteLength`.
	 */
	private exceedsMaxKeySize(key: string): boolean {
		if (key.length > this._maxKeySize) {
			return true;
		}
		if (key.length * 3 <= this._maxKeySize) {
			return false;
		}
		return Buffer.byteLength(key) > this._maxKeySize;
	}

	/**
	 * Look up nodes for a resolved key and connect each disconnected node.
	 * Use `originalKey` in the error message when the cluster has no nodes.
	 */
	private async connectNodesByKey(
		resolvedKey: string,
		originalKey: string,
	): Promise<Array<MemcacheNode>> {
		const nodes = this._hash.getNodesByKey(resolvedKey);
		if (nodes.length === 0) {
			throw new Error(`No node available for key: ${originalKey}`);
		}

		// Single-key commands reach this path only when a node is not connected.
		for (const node of nodes) {
			if (!node.isConnected()) {
				await node.connectForRequest();
			}
		}

		return nodes;
	}

	/**
	 * The nodes for a key when all of them are connected (the common case),
	 * so a command goes out without an await first. Otherwise undefined: the
	 * caller then awaits connectNodesByKey(), which connects them.
	 */
	private connectedNodesByKey(key: string): MemcacheNode[] | undefined {
		const nodes = this._hash.getNodesByKey(key);
		for (const node of nodes) {
			if (!node.isConnected()) {
				return undefined;
			}
		}

		return nodes.length > 0 ? nodes : undefined;
	}

	/**
	 * Run a storage command on the nodes. A large value is written after the
	 * command line as its own part: joined to the command string, it was
	 * copied once more before being encoded.
	 */
	private store(
		line: string,
		value: string,
		bytes: number,
		nodes: MemcacheNode[],
	): Promise<unknown[]> {
		if (bytes < LARGE_VALUE_BYTES) {
			return this.execute(`${line}\r\n${value}`, nodes);
		}

		return this.execute(line, nodes, { commandOptions: { data: value } });
	}

	/**
	 * Execute a command on a single node with retry logic. Commands without
	 * retries don't come here: execute() sends them directly.
	 * @param {MemcacheNode} node - The node to execute on
	 * @param {string} command - The command string
	 * @param {CommandOptions} commandOptions - Optional command options
	 * @param {number} maxRetries - Maximum number of retry attempts
	 * @param {number} retryDelay - Base delay between retries in milliseconds
	 * @param {RetryBackoffFunction} retryBackoff - Function to calculate backoff delay
	 * @returns {Promise<unknown>} Result or undefined on failure
	 */
	private async executeWithRetry(
		node: MemcacheNode,
		command: string,
		commandOptions: CommandOptions | undefined,
		maxRetries: number,
		retryDelay: number,
		retryBackoff: RetryBackoffFunction,
	): Promise<unknown> {
		for (let attempt = 0; attempt <= maxRetries; attempt++) {
			try {
				return await node.command(command, commandOptions);
			} catch (error) {
				// A request refused for maxPendingCommands fails at once: a retry
				// would only wait and add to the load
				if (attempt >= maxRetries || error instanceof PendingLimitError) {
					break;
				}

				const delay = retryBackoff(attempt, retryDelay);
				if (delay > 0) {
					await this.sleep(delay);
				}

				// Try reconnecting if disconnected
				/* v8 ignore next 3 -- @preserve */
				if (!node.isConnected()) {
					try {
						await node.connect();
					} catch {
						// Continue to next retry attempt even if reconnect fails
					}
				}
			}
		}

		/* v8 ignore next -- @preserve */
		return undefined;
	}

	/**
	 * Update all nodes with current keepAlive settings
	 */
	private updateNodes(): void {
		// Update all nodes with the current keepAlive settings
		for (const node of this._nodes) {
			node.keepAlive = this._keepAlive;
			node.keepAliveDelay = this._keepAliveDelay;
		}
	}

	/**
	 * Forward events from a MemcacheNode to the Memcache instance
	 */
	private forwardNodeEvents(node: MemcacheNode): void {
		node.on("connect", () => this.emit(MemcacheEvents.CONNECT, node.id));
		node.on("close", () => this.emit(MemcacheEvents.CLOSE, node.id));
		node.on("error", (err: Error) =>
			this.emit(MemcacheEvents.ERROR, node.id, err),
		);
		node.on("timeout", () => this.emit(MemcacheEvents.TIMEOUT, node.id));
		node.on("hit", (key: string, value: string) =>
			this.emit(MemcacheEvents.HIT, key, value),
		);
		node.on("miss", (key: string) => this.emit(MemcacheEvents.MISS, key));
	}

	private async startAutoDiscovery(): Promise<void> {
		const options = this._autoDiscoverOptions;
		/* v8 ignore next -- @preserve */
		if (!options) {
			return;
		}

		/* v8 ignore start -- @preserve */
		const configEndpoint =
			options.configEndpoint ||
			(this._nodes.length > 0 ? this._nodes[0].id : "localhost:11211");
		/* v8 ignore stop -- @preserve */

		this._autoDiscovery = new AutoDiscovery({
			configEndpoint,
			pollingInterval: options.pollingInterval ?? 60_000,
			useLegacyCommand: options.useLegacyCommand ?? false,
			timeout: this._timeout,
			keepAlive: this._keepAlive,
			keepAliveDelay: this._keepAliveDelay,
			sasl: this._sasl,
			tls: this._tls !== undefined ? this._tls : this._nodes[0]?.tls,
		});

		/* v8 ignore next -- @preserve */
		this._autoDiscovery.on("autoDiscover", (config: ClusterConfig) => {
			this.emit(MemcacheEvents.AUTO_DISCOVER, config);
		});
		/* v8 ignore next -- @preserve */
		this._autoDiscovery.on("autoDiscoverError", (error: Error) => {
			this.emit(MemcacheEvents.AUTO_DISCOVER_ERROR, error);
		});
		this._autoDiscovery.on(
			"autoDiscoverUpdate",
			/* v8 ignore next -- @preserve */
			async (config: ClusterConfig) => {
				this.emit(MemcacheEvents.AUTO_DISCOVER_UPDATE, config);
				try {
					await this.applyClusterConfig(config);
				} catch (error) {
					this.emit(MemcacheEvents.AUTO_DISCOVER_ERROR, error);
				}
			},
		);

		try {
			const initialConfig = await this._autoDiscovery.start();
			/* v8 ignore next -- @preserve */
			await this.applyClusterConfig(initialConfig);
		} catch (error) {
			// Discovery errors are non-fatal
			this.emit(MemcacheEvents.AUTO_DISCOVER_ERROR, error);
		}
	}

	private async applyClusterConfig(config: ClusterConfig): Promise<void> {
		if (config.nodes.length === 0) {
			this.emit(
				MemcacheEvents.AUTO_DISCOVER_ERROR,
				new Error("Discovery returned zero nodes; keeping current topology"),
			);
			return;
		}

		const discoveredNodeIds = new Set(
			config.nodes.map((n) => AutoDiscovery.nodeId(n)),
		);

		const currentNodeIds = new Set(this.nodeIds);

		// Add new nodes
		for (const node of config.nodes) {
			const id = AutoDiscovery.nodeId(node);
			if (!currentNodeIds.has(id)) {
				try {
					await this.addDiscoveredNode(node);
				} catch (error) {
					this.emit(MemcacheEvents.ERROR, id, error);
				}
			}
		}

		// Remove nodes no longer in the cluster
		for (const nodeId of currentNodeIds) {
			if (!discoveredNodeIds.has(nodeId)) {
				try {
					await this.removeNode(nodeId);
				} catch (error) {
					this.emit(MemcacheEvents.ERROR, nodeId, error);
				}
			}
		}
	}

	/**
	 * TLS applied to newly discovered nodes: client-level option, else the
	 * auto-discovery config-endpoint option (`memcaches://` infers `true`).
	 */
	private get effectiveTls(): MemcacheTlsOption | undefined {
		return this._tls ?? this._autoDiscovery?.tls;
	}

	/**
	 * Merge SNI (`servername`) into TLS options when discovery returns a DNS
	 * hostname plus an IP. Connecting to the IP keeps node IDs stable; SNI
	 * and certificate verification still use the hostname (required for
	 * ElastiCache in-transit encryption).
	 */
	private tlsOptionsForDiscoveredNode(
		node: DiscoveredNode,
	): MemcacheTlsOption | undefined {
		const tls = this.effectiveTls;
		if (!tls) {
			return tls;
		}

		const connectingHost = node.ip || node.hostname;
		if (
			!node.hostname ||
			node.hostname === connectingHost ||
			node.hostname.includes(":") ||
			/^\d{1,3}(?:\.\d{1,3}){3}$/.test(node.hostname)
		) {
			return tls;
		}

		const base = tls === true ? {} : { ...tls };
		if (base.servername) {
			return tls;
		}
		return { ...base, servername: node.hostname };
	}

	private async addDiscoveredNode(node: DiscoveredNode): Promise<void> {
		const host = node.ip || node.hostname;
		const tls = this.tlsOptionsForDiscoveredNode(node);
		if (tls) {
			await this.addNode(
				new MemcacheNode(host, node.port, {
					timeout: this._timeout,
					maxPendingCommands: this._maxPendingCommands,
					keepAlive: this._keepAlive,
					keepAliveDelay: this._keepAliveDelay,
					sasl: this._sasl,
					tls,
				}),
			);
			return;
		}

		const wrappedHost = host.includes(":") ? `[${host}]` : host;
		await this.addNode(`${wrappedHost}:${node.port}`);
	}
}

export {
	AutoDiscovery,
	BroadcastHash,
	createNode,
	Hashery,
	MemcacheNode,
	ModulaHash,
};
export default Memcache;
