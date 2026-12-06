import type { Hashery } from "hashery";
import type {
	CommandOptions,
	MemcacheNode,
	MemcacheTlsOption,
} from "./node.js";

export type { MemcacheTlsOption } from "./node.js";

/**
 * SASL authentication credentials for connecting to a secured memcache server.
 */
export interface SASLCredentials {
	/**
	 * Username for SASL authentication
	 */
	username: string;
	/**
	 * Password for SASL authentication
	 */
	password: string;
	/**
	 * SASL mechanism to use (default: 'PLAIN')
	 * Currently only 'PLAIN' is supported.
	 */
	mechanism?: "PLAIN";
}

export enum MemcacheEvents {
	CONNECT = "connect",
	QUIT = "quit",
	HIT = "hit",
	MISS = "miss",
	ERROR = "error",
	WARN = "warn",
	INFO = "info",
	TIMEOUT = "timeout",
	CLOSE = "close",
	AUTO_DISCOVER = "autoDiscover",
	AUTO_DISCOVER_ERROR = "autoDiscoverError",
	AUTO_DISCOVER_UPDATE = "autoDiscoverUpdate",
}

/**
 * Function to calculate delay between retry attempts.
 * @param attempt - The current attempt number (0-indexed)
 * @param baseDelay - The base delay in milliseconds
 * @returns The delay in milliseconds before the next retry
 */
export type RetryBackoffFunction = (
	attempt: number,
	baseDelay: number,
) => number;

export interface HashProvider {
	name: string;
	nodes: Array<MemcacheNode>;
	addNode: (node: MemcacheNode) => void;
	removeNode: (id: string) => void;
	getNode: (id: string) => MemcacheNode | undefined;
	getNodesByKey: (key: string) => Array<MemcacheNode>;
}

export interface MemcacheOptions {
	/**
	 * Array of node URIs or MemcacheNode instances to add to the consistent hashing ring.
	 * Examples: ["localhost:11211", "memcache://192.168.1.100:11212", "server3:11213"]
	 * Can also pass MemcacheNode instances directly: [createNode("localhost", 11211), createNode("server2", 11211)]
	 */
	nodes?: (string | MemcacheNode)[];
	/**
	 * The timeout for Memcache operations.
	 * @default 5000
	 */
	timeout?: number;
	/**
	 * The most requests each node keeps waiting for a response or for its
	 * connection to open. A request made while a node has that many fails at
	 * once and is not retried. On an open connection it fails like any
	 * failed command: `set()` resolves `false` and `get()` `undefined`. While
	 * the connection is being opened it fails like a failed connection:
	 * single-key commands reject. `0`, or anything below 1 or not finite,
	 * means no limit.
	 * @default 0
	 */
	maxPendingCommands?: number;
	/**
	 * Whether to keep the connection alive.
	 * @default true
	 */
	keepAlive?: boolean;
	/**
	 * The delay before the connection is kept alive.
	 * @default 1000
	 */
	keepAliveDelay?: number;

	/**
	 * The hash provider used to determine the distribution on each item is placed based
	 * on the number of nodes and hashing. By default it uses KetamaHash as the provider
	 */
	hash?: HashProvider;

	/**
	 * The number of retry attempts for failed commands.
	 * Set to 0 to disable retries.
	 * @default 0
	 */
	retries?: number;

	/**
	 * The base delay in milliseconds between retry attempts.
	 * @default 100
	 */
	retryDelay?: number;

	/**
	 * Function to calculate backoff delay between retries.
	 * Receives (attempt, baseDelay) and returns delay in ms.
	 * @default defaultRetryBackoff (fixed delay)
	 */
	retryBackoff?: RetryBackoffFunction;

	/**
	 * When true, retries are only performed for commands marked as idempotent.
	 * This prevents accidental double-execution of non-idempotent operations
	 * (like incr, decr, append) if the server applies the command but the
	 * client doesn't receive the response before a timeout/disconnect.
	 * @default true
	 */
	retryOnlyIdempotent?: boolean;

	/**
	 * SASL authentication credentials for all nodes.
	 * When provided, nodes will authenticate using SASL PLAIN mechanism
	 * before accepting commands.
	 */
	sasl?: SASLCredentials;

	/**
	 * When true, nodes will not connect until the first command is executed.
	 * When false, nodes connect eagerly during construction.
	 * @default true
	 */
	lazyConnect?: boolean;

	/**
	 * The maximum allowed key size in UTF-8 bytes. The memcache protocol limit is 250 bytes.
	 * @default 250
	 */
	maxKeySize?: number;

	/**
	 * Controls hashing of keys whose UTF-8 byte length exceeds `maxKeySize`.
	 * - `false` (default): oversized keys throw a validation error.
	 * - `true`: oversized keys are deterministically hashed with a default
	 *   `Hashery` instance (djb2 sync) before being sent to the server.
	 * - a `Hashery` instance: oversized keys are hashed with that instance,
	 *   so callers can pick `fnv1` / `murmur` / `crc32`, plug in custom
	 *   providers, enable caching, etc.
	 *
	 * Note: hashing is one-way and can collide. Two distinct long keys could
	 * map to the same hashed key.
	 * @default false
	 */
	hashLargeKey?: boolean | Hashery;

	/**
	 * The maximum allowed value size in bytes. Memcached default max is 1048576 (1 MiB).
	 * @default 1048576
	 */
	maxValueSize?: number;

	/**
	 * The maximum allowed expiration time in seconds. Memcached treats values greater
	 * than 2592000 (30 days) as absolute Unix timestamps, so the default rejects any
	 * ambiguous relative TTLs. `0` (no expiration) is always allowed. Raise this value
	 * if you need to pass Unix timestamps as expirations.
	 * @default 2592000
	 */
	maxExpiration?: number;

	/**
	 * Enable TLS for all node connections, including Auto Discovery's
	 * configuration-endpoint connection.
	 * - `true`: connect using TLS with Node's default trust store. This is the
	 *   typical setting for servers with publicly-trusted certificates
	 *   (e.g. AWS ElastiCache Serverless, which requires TLS).
	 * - a `tls.ConnectionOptions` object: connect using TLS with the provided
	 *   options (e.g. `{ ca }` for a private certificate authority).
	 * - `false` / `undefined` (default): connect using plain TCP.
	 * @default undefined
	 */
	tls?: MemcacheTlsOption;

	/**
	 * AWS ElastiCache Auto Discovery configuration.
	 * When enabled, the client will periodically poll the configuration endpoint
	 * to detect cluster topology changes and automatically update the node list.
	 */
	autoDiscover?: AutoDiscoverOptions;
}

export interface MemcacheStats {
	[key: string]: string;
}

/**
 * Configuration for AWS ElastiCache Auto Discovery.
 * When enabled, the client connects to a configuration endpoint and periodically
 * polls for cluster topology changes, automatically adding/removing nodes.
 */
export interface AutoDiscoverOptions {
	/**
	 * Enable auto discovery of cluster nodes.
	 */
	enabled: boolean;
	/**
	 * How often to poll for topology changes, in milliseconds.
	 * @default 60000
	 */
	pollingInterval?: number;
	/**
	 * The configuration endpoint to use for discovery.
	 * This is typically the .cfg endpoint from ElastiCache.
	 * If not specified, the first node in the nodes array will be used.
	 */
	configEndpoint?: string;
	/**
	 * Use the legacy `get AmazonElastiCache:cluster` command
	 * instead of `config get cluster` (for engine versions < 1.4.14).
	 * @default false
	 */
	useLegacyCommand?: boolean;
}

/**
 * Represents a discovered node from the ElastiCache cluster configuration.
 */
export interface DiscoveredNode {
	/** The hostname of the node */
	hostname: string;
	/** The IP address of the node (may be empty string) */
	ip: string;
	/** The port number of the node */
	port: number;
}

/**
 * Represents the parsed result of an ElastiCache cluster config response.
 */
export interface ClusterConfig {
	/** The config version number (increments on topology changes) */
	version: number;
	/** The list of discovered nodes */
	nodes: DiscoveredNode[];
}

export interface ExecuteOptions {
	/** Command options passed to node.command() */
	commandOptions?: CommandOptions;

	/**
	 * Override the number of retries for this specific execution.
	 * If undefined, uses the instance-level retries setting.
	 */
	retries?: number;

	/**
	 * Override the retry delay for this specific execution.
	 * If undefined, uses the instance-level retryDelay setting.
	 */
	retryDelay?: number;

	/**
	 * Override the backoff function for this specific execution.
	 * If undefined, uses the instance-level retryBackoff setting.
	 */
	retryBackoff?: RetryBackoffFunction;

	/**
	 * Mark this command as idempotent, allowing retries even when
	 * retryOnlyIdempotent is true. Set this for read operations (get, gets)
	 * or operations that are safe to repeat (set with same value).
	 * @default false
	 */
	idempotent?: boolean;
}
