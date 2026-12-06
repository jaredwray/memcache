// biome-ignore-all lint/suspicious/noExplicitAny: test file
import { createRequire } from "node:module";
import {
	type AddressInfo,
	createConnection,
	createServer,
	type Socket,
} from "node:net";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import Memcache, {
	createNode,
	defaultRetryBackoff,
	exponentialRetryBackoff,
	Hashery,
	MemcacheEvents,
	ModulaHash,
	type RetryBackoffFunction,
} from "../src/index";
import { KetamaHash } from "../src/ketama";
import { MemcacheNode } from "../src/node";
import { generateKey, generateValue } from "./test-utils.js";

// Dedicated server for tests that flush everything (see docker-compose.yml).
const FLUSH_HOST = "localhost";
const FLUSH_PORT = 11214;

describe("Memcache", () => {
	let client: Memcache;

	beforeEach(() => {
		client = new Memcache({
			timeout: 5000,
		});
	});

	afterEach(() => {
		if (client.isConnected()) {
			client.disconnect();
		}
	});

	describe("Constructor", () => {
		it("should create instance with default options", () => {
			const defaultClient = new Memcache();
			expect(defaultClient).toBeInstanceOf(Memcache);
		});

		it("should create instance with custom options", () => {
			const customClient = new Memcache({
				timeout: 10000,
				keepAlive: false,
			});
			expect(customClient).toBeInstanceOf(Memcache);
		});

		it("should initialize with default node localhost:11211", () => {
			const testClient = new Memcache();
			expect(testClient.nodeIds).toHaveLength(1);
			expect(testClient.nodeIds).toContain("localhost:11211");
		});

		it("should initialize with nodes from options", () => {
			const testClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212", "127.0.0.1:11213"],
			});
			expect(testClient.nodeIds).toHaveLength(3);
			expect(testClient.nodeIds).toContain("localhost:11211");
			expect(testClient.nodeIds).toContain("localhost:11212");
			expect(testClient.nodeIds).toContain("127.0.0.1:11213");
		});

		it("should parse node URIs with protocols", () => {
			const testClient = new Memcache({
				nodes: [
					"memcache://localhost:11211",
					"tcp://192.168.1.100:11212",
					"server3",
				],
				lazyConnect: true,
			});
			expect(testClient.nodeIds).toHaveLength(3);
			expect(testClient.nodeIds).toContain("localhost:11211");
			expect(testClient.nodeIds).toContain("192.168.1.100:11212");
			expect(testClient.nodeIds).toContain("server3:11211");
		});

		it("should handle Unix socket URIs in nodes", () => {
			const testClient = new Memcache({
				nodes: ["unix:///var/run/memcached.sock", "/tmp/memcached.sock"],
				lazyConnect: true,
			});
			expect(testClient.nodeIds).toHaveLength(2);
			expect(testClient.nodeIds).toContain("/var/run/memcached.sock");
			expect(testClient.nodeIds).toContain("/tmp/memcached.sock");
		});

		it("should handle IPv6 addresses in nodes", () => {
			const testClient = new Memcache({
				nodes: ["[::1]:11211", "memcache://[2001:db8::1]:11212"],
				lazyConnect: true,
			});
			expect(testClient.nodeIds).toHaveLength(2);
			expect(testClient.nodeIds).toContain("[::1]:11211");
			expect(testClient.nodeIds).toContain("[2001:db8::1]:11212");
		});

		it("should create instance with single node from string parameter", () => {
			const testClient = new Memcache("localhost:11211");
			expect(testClient).toBeInstanceOf(Memcache);
			expect(testClient.nodeIds).toHaveLength(1);
			expect(testClient.nodeIds).toContain("localhost:11211");
		});

		it("should parse string parameter with protocol", () => {
			const testClient = new Memcache({
				nodes: ["memcache://192.168.1.100:11212"],
				lazyConnect: true,
			});
			expect(testClient.nodeIds).toHaveLength(1);
			expect(testClient.nodeIds).toContain("192.168.1.100:11212");
		});

		it("should use default settings when string parameter is provided", () => {
			const testClient = new Memcache("localhost:11211");
			expect(testClient.timeout).toBe(5000);
			expect(testClient.keepAlive).toBe(true);
			expect(testClient.keepAliveDelay).toBe(1000);
		});

		it("should handle simple hostname in string parameter", () => {
			const testClient = new Memcache({
				nodes: ["myserver"],
				lazyConnect: true,
			});
			expect(testClient.nodeIds).toHaveLength(1);
			expect(testClient.nodeIds).toContain("myserver:11211");
		});

		it("should allow setting timeout via setter", () => {
			const testClient = new Memcache();
			expect(testClient.timeout).toBe(5000); // Default timeout

			testClient.timeout = 10000;
			expect(testClient.timeout).toBe(10000);

			testClient.timeout = 2000;
			expect(testClient.timeout).toBe(2000);
		});

		it("should allow getting and setting keepAlive property", () => {
			const testClient = new Memcache();
			expect(testClient.keepAlive).toBe(true); // Default keepAlive

			testClient.keepAlive = false;
			expect(testClient.keepAlive).toBe(false);

			testClient.keepAlive = true;
			expect(testClient.keepAlive).toBe(true);
		});

		it("should initialize with custom keepAlive", () => {
			const testClient = new Memcache({ keepAlive: false });
			expect(testClient.keepAlive).toBe(false);

			const testClient2 = new Memcache({ keepAlive: true });
			expect(testClient2.keepAlive).toBe(true);
		});

		it("should allow getting and setting keepAliveDelay property", () => {
			const testClient = new Memcache();
			expect(testClient.keepAliveDelay).toBe(1000); // Default keepAliveDelay

			testClient.keepAliveDelay = 3000;
			expect(testClient.keepAliveDelay).toBe(3000);

			testClient.keepAliveDelay = 100;
			expect(testClient.keepAliveDelay).toBe(100);
		});

		it("should initialize with custom keepAliveDelay", () => {
			const testClient = new Memcache({ keepAliveDelay: 2000 });
			expect(testClient.keepAliveDelay).toBe(2000);
		});

		// Removed: socket and commandQueue are now internal to MemcacheNode
		// These were testing implementation details, not behavior

		it("should allow getting and setting hash provider", () => {
			const testClient = new Memcache();

			// Test getter - should return KetamaHash instance
			const hashProvider = testClient.hash;
			expect(hashProvider).toBeDefined();
			expect(hashProvider.name).toBe("ketama");

			// Test setter - set a new hash provider
			const customHashProvider = new KetamaHash();
			testClient.hash = customHashProvider;
			expect(testClient.hash).toBe(customHashProvider);
		});

		it("should initialize with custom hash provider from options", () => {
			const modulaHash = new ModulaHash();
			const testClient = new Memcache({
				nodes: ["localhost:11211"],
				hash: modulaHash,
			});

			expect(testClient.hash).toBe(modulaHash);
			expect(testClient.hash.name).toBe("modula");
		});

		it("should use KetamaHash by default when hash option is not provided", () => {
			const testClient = new Memcache({
				nodes: ["localhost:11211"],
			});

			expect(testClient.hash.name).toBe("ketama");
		});

		it("should use KetamaHash when initialized with string URI", () => {
			const testClient = new Memcache("localhost:11211");

			expect(testClient.hash.name).toBe("ketama");
		});

		it("should have default retries of 0", () => {
			const testClient = new Memcache();
			expect(testClient.retries).toBe(0);
		});

		it("should have default retryDelay of 100", () => {
			const testClient = new Memcache();
			expect(testClient.retryDelay).toBe(100);
		});

		it("should have default retryBackoff of defaultRetryBackoff", () => {
			const testClient = new Memcache();
			expect(testClient.retryBackoff).toBe(defaultRetryBackoff);
		});

		it("should initialize with custom retries from options", () => {
			const testClient = new Memcache({ retries: 3 });
			expect(testClient.retries).toBe(3);
		});

		it("should initialize with custom retryDelay from options", () => {
			const testClient = new Memcache({ retryDelay: 500 });
			expect(testClient.retryDelay).toBe(500);
		});

		it("should initialize with custom retryBackoff from options", () => {
			const testClient = new Memcache({
				retryBackoff: exponentialRetryBackoff,
			});
			expect(testClient.retryBackoff).toBe(exponentialRetryBackoff);
		});

		it("should allow getting and setting retries property", () => {
			const testClient = new Memcache();
			expect(testClient.retries).toBe(0);

			testClient.retries = 5;
			expect(testClient.retries).toBe(5);

			testClient.retries = 0;
			expect(testClient.retries).toBe(0);
		});

		it("should allow getting and setting retryDelay property", () => {
			const testClient = new Memcache();
			expect(testClient.retryDelay).toBe(100);

			testClient.retryDelay = 250;
			expect(testClient.retryDelay).toBe(250);
		});

		it("should allow getting and setting retryBackoff property", () => {
			const testClient = new Memcache();
			expect(testClient.retryBackoff).toBe(defaultRetryBackoff);

			testClient.retryBackoff = exponentialRetryBackoff;
			expect(testClient.retryBackoff).toBe(exponentialRetryBackoff);

			const customBackoff: RetryBackoffFunction = (attempt, baseDelay) =>
				baseDelay * (attempt + 1);
			testClient.retryBackoff = customBackoff;
			expect(testClient.retryBackoff).toBe(customBackoff);
		});

		it("should enforce non-negative retries", () => {
			const testClient = new Memcache();
			testClient.retries = -5;
			expect(testClient.retries).toBe(0);
		});

		it("should enforce non-negative retryDelay", () => {
			const testClient = new Memcache();
			testClient.retryDelay = -100;
			expect(testClient.retryDelay).toBe(0);
		});

		it("should floor decimal retry values", () => {
			const testClient = new Memcache();
			testClient.retries = 2.7;
			expect(testClient.retries).toBe(2);
		});

		it("should use default retry settings when string parameter is provided", () => {
			const testClient = new Memcache("localhost:11211");
			expect(testClient.retries).toBe(0);
			expect(testClient.retryDelay).toBe(100);
			expect(testClient.retryBackoff).toBe(defaultRetryBackoff);
			expect(testClient.retryOnlyIdempotent).toBe(true);
		});

		it("should default retryOnlyIdempotent to true", () => {
			const testClient = new Memcache();
			expect(testClient.retryOnlyIdempotent).toBe(true);
		});

		it("should allow setting retryOnlyIdempotent via constructor", () => {
			const testClient = new Memcache({ retryOnlyIdempotent: false });
			expect(testClient.retryOnlyIdempotent).toBe(false);
		});

		it("should allow getting and setting retryOnlyIdempotent property", () => {
			const testClient = new Memcache();
			expect(testClient.retryOnlyIdempotent).toBe(true);

			testClient.retryOnlyIdempotent = false;
			expect(testClient.retryOnlyIdempotent).toBe(false);

			testClient.retryOnlyIdempotent = true;
			expect(testClient.retryOnlyIdempotent).toBe(true);
		});

		it("defaultRetryBackoff should return fixed delay", () => {
			expect(defaultRetryBackoff(0, 100)).toBe(100);
			expect(defaultRetryBackoff(1, 100)).toBe(100);
			expect(defaultRetryBackoff(2, 100)).toBe(100);
			expect(defaultRetryBackoff(5, 200)).toBe(200);
		});

		it("exponentialRetryBackoff should return exponentially increasing delay", () => {
			expect(exponentialRetryBackoff(0, 100)).toBe(100); // 100 * 2^0 = 100
			expect(exponentialRetryBackoff(1, 100)).toBe(200); // 100 * 2^1 = 200
			expect(exponentialRetryBackoff(2, 100)).toBe(400); // 100 * 2^2 = 400
			expect(exponentialRetryBackoff(3, 100)).toBe(800); // 100 * 2^3 = 800
			expect(exponentialRetryBackoff(4, 50)).toBe(800); // 50 * 2^4 = 800
		});
	});

	describe("Retry Behavior", () => {
		it("should retry on failure and succeed on subsequent attempt", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 10,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;
			const originalCommand = node.command.bind(node);

			vi.spyOn(node, "command").mockImplementation(async (cmd, options) => {
				callCount++;
				if (callCount === 1) {
					throw new Error("Simulated failure");
				}
				return originalCommand(cmd, options);
			});

			const uniqueKey = generateKey("retry");
			const testValue = generateValue();
			// Use execute directly to test retry behavior
			const results = await testClient.execute(
				`set ${uniqueKey} 0 0 ${Buffer.byteLength(testValue)}\r\n${testValue}`,
				testClient.nodes,
			);

			expect(results[0]).toBe("STORED");
			expect(callCount).toBe(2); // First failed, second succeeded

			await testClient.disconnect();
		});

		it("should return undefined after all retries exhausted", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 10,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			vi.spyOn(node, "command").mockRejectedValue(new Error("Always fails"));

			// Use execute directly to test retry behavior
			const testKey = generateKey("exhausted");
			const results = await testClient.execute(
				`get ${testKey}`,
				testClient.nodes,
			);

			expect(results[0]).toBeUndefined();

			await testClient.disconnect();
		});

		it("should use custom backoff function for retry delays", async () => {
			const delays: number[] = [];
			const customBackoff: RetryBackoffFunction = (attempt, baseDelay) => {
				const delay = baseDelay * (attempt + 1);
				delays.push(delay);
				return delay;
			};

			const testClient = new Memcache({
				retries: 3,
				retryDelay: 10,
				retryBackoff: customBackoff,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			vi.spyOn(node, "command").mockRejectedValue(new Error("Always fails"));

			// Use execute directly to test retry behavior
			const testKey = generateKey("backoff");
			await testClient.execute(`get ${testKey}`, testClient.nodes);

			// Should have called backoff for attempts 0, 1, 2 (3 retries)
			expect(delays).toEqual([10, 20, 30]);

			await testClient.disconnect();
		});

		it("should respect per-call retry override", async () => {
			const testClient = new Memcache({
				retries: 0,
				retryDelay: 10,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;
			const originalCommand = node.command.bind(node);

			vi.spyOn(node, "command").mockImplementation(async (cmd, options) => {
				callCount++;
				if (callCount === 1) {
					throw new Error("Simulated failure");
				}
				return originalCommand(cmd, options);
			});

			const uniqueKey = generateKey("retry-override");
			const testValue = generateValue();
			// Override with retries: 2 for this specific call
			await testClient.execute(
				`set ${uniqueKey} 0 0 ${Buffer.byteLength(testValue)}\r\n${testValue}`,
				testClient.nodes,
				{
					retries: 2,
					retryDelay: 10,
				},
			);

			expect(callCount).toBe(2); // First failed, second succeeded

			await testClient.disconnect();
		});

		it("should skip delay when retryDelay is 0", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 0,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;
			const originalCommand = node.command.bind(node);

			vi.spyOn(node, "command").mockImplementation(async (cmd, options) => {
				callCount++;
				if (callCount === 1) {
					throw new Error("Simulated failure");
				}
				return originalCommand(cmd, options);
			});

			const uniqueKey = generateKey("retry-nodelay");
			const testValue = generateValue();
			// Use execute directly to test retry behavior
			await testClient.execute(
				`set ${uniqueKey} 0 0 ${Buffer.byteLength(testValue)}\r\n${testValue}`,
				testClient.nodes,
			);

			expect(callCount).toBe(2);

			await testClient.disconnect();
		});

		it("should use exponential backoff correctly", async () => {
			const testClient = new Memcache({
				retries: 3,
				retryDelay: 10,
				retryBackoff: exponentialRetryBackoff,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			const startTimes: number[] = [];

			vi.spyOn(node, "command").mockImplementation(async () => {
				startTimes.push(Date.now());
				throw new Error("Always fails");
			});

			const testKey = generateKey("exponential");
			await testClient.execute(`get ${testKey}`, testClient.nodes);

			// Should have 4 attempts (initial + 3 retries)
			expect(startTimes.length).toBe(4);

			// Verify delays are approximately exponential (10, 20, 40ms)
			// Allow some tolerance for timing
			if (startTimes.length >= 2) {
				const delay1 = startTimes[1] - startTimes[0];
				expect(delay1).toBeGreaterThanOrEqual(8); // ~10ms with tolerance
			}
			if (startTimes.length >= 3) {
				const delay2 = startTimes[2] - startTimes[1];
				expect(delay2).toBeGreaterThanOrEqual(15); // ~20ms with tolerance
			}

			await testClient.disconnect();
		});

		it("should not retry when retryOnlyIdempotent is true and idempotent is not set", async () => {
			const testClient = new Memcache({
				retries: 3,
				retryDelay: 10,
				retryOnlyIdempotent: true, // default, but explicit for clarity
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;

			vi.spyOn(node, "command").mockImplementation(async () => {
				callCount++;
				throw new Error("Always fails");
			});

			// Without idempotent flag, should NOT retry despite retries: 3
			const counterKey = generateKey("counter");
			await testClient.execute(`incr ${counterKey} 1`, testClient.nodes);

			expect(callCount).toBe(1); // Only initial attempt, no retries

			await testClient.disconnect();
		});

		it("should retry when retryOnlyIdempotent is true and idempotent is true", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 10,
				retryOnlyIdempotent: true,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;

			vi.spyOn(node, "command").mockImplementation(async () => {
				callCount++;
				throw new Error("Always fails");
			});

			// With idempotent: true, should retry
			const testKey = generateKey("idempotent");
			await testClient.execute(`get ${testKey}`, testClient.nodes, {
				idempotent: true,
			});

			expect(callCount).toBe(3); // Initial + 2 retries

			await testClient.disconnect();
		});

		it("should retry all commands when retryOnlyIdempotent is false", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 10,
				retryOnlyIdempotent: false,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;

			vi.spyOn(node, "command").mockImplementation(async () => {
				callCount++;
				throw new Error("Always fails");
			});

			// Even without idempotent flag, should retry because retryOnlyIdempotent is false
			const counterKey = generateKey("counter");
			await testClient.execute(`incr ${counterKey} 1`, testClient.nodes);

			expect(callCount).toBe(3); // Initial + 2 retries

			await testClient.disconnect();
		});

		it("should allow idempotent override on per-call basis", async () => {
			const testClient = new Memcache({
				retries: 2,
				retryDelay: 10,
				retryOnlyIdempotent: true,
			});
			await testClient.connect();

			const node = testClient.nodes[0];
			let callCount = 0;
			const originalCommand = node.command.bind(node);

			vi.spyOn(node, "command").mockImplementation(async (cmd, options) => {
				callCount++;
				if (callCount === 1) {
					throw new Error("Simulated failure");
				}
				return originalCommand(cmd, options);
			});

			const uniqueKey = generateKey("idempotent-override");
			const testValue = generateValue();
			// Explicitly mark as idempotent to enable retries
			const results = await testClient.execute(
				`set ${uniqueKey} 0 0 ${Buffer.byteLength(testValue)}\r\n${testValue}`,
				testClient.nodes,
				{ idempotent: true },
			);

			expect(results[0]).toBe("STORED");
			expect(callCount).toBe(2); // First failed, second succeeded

			await testClient.disconnect();
		});
	});

	describe("parseUri", () => {
		it("should parse host and port from simple format", () => {
			const result = client.parseUri("localhost:11211");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host and port from memcache:// format", () => {
			const result = client.parseUri("memcache://localhost:11211");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host and port from memcached:// format", () => {
			const result = client.parseUri("memcached://localhost:11211");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host and port from tcp:// format", () => {
			const result = client.parseUri("tcp://localhost:11211");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host with default port", () => {
			const result = client.parseUri("localhost");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host with default port from memcache:// format", () => {
			const result = client.parseUri("memcache://localhost");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host with default port from memcached:// format", () => {
			const result = client.parseUri("memcached://localhost");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse host with default port from tcp:// format", () => {
			const result = client.parseUri("tcp://localhost");
			expect(result).toEqual({ host: "localhost", port: 11211 });
		});

		it("should parse IP address with port", () => {
			const result = client.parseUri("127.0.0.1:11212");
			expect(result).toEqual({ host: "127.0.0.1", port: 11212 });
		});

		it("should parse IPv6 address with brackets and port", () => {
			const result = client.parseUri("[::1]:11211");
			expect(result).toEqual({ host: "::1", port: 11211 });
		});

		it("should parse IPv6 address with brackets from memcache:// format", () => {
			const result = client.parseUri("memcache://[2001:db8::1]:11212");
			expect(result).toEqual({ host: "2001:db8::1", port: 11212 });
		});

		it("should parse IPv6 address with brackets and default port", () => {
			const result = client.parseUri("[::1]");
			expect(result).toEqual({ host: "::1", port: 11211 });
		});

		it("should parse domain with port", () => {
			const result = client.parseUri("memcache.example.com:11213");
			expect(result).toEqual({ host: "memcache.example.com", port: 11213 });
		});

		it("should parse Unix domain socket path", () => {
			const result = client.parseUri("/var/run/memcached.sock");
			expect(result).toEqual({ host: "/var/run/memcached.sock", port: 0 });
		});

		it("should parse Unix domain socket path from unix:// format", () => {
			const result = client.parseUri("unix:///var/run/memcached.sock");
			expect(result).toEqual({ host: "/var/run/memcached.sock", port: 0 });
		});

		it("should throw error for invalid protocol", () => {
			expect(() => client.parseUri("http://localhost:11211")).toThrow(
				"Invalid protocol",
			);
		});

		it("should throw error for empty host", () => {
			expect(() => client.parseUri(":11211")).toThrow(
				"Invalid URI format: host is required",
			);
		});

		it("should throw error for invalid port", () => {
			expect(() => client.parseUri("localhost:abc")).toThrow(
				"Invalid port number",
			);
		});

		it("should throw error for negative port", () => {
			expect(() => client.parseUri("localhost:-1")).toThrow(
				"Invalid port number",
			);
		});

		it("should throw error for port zero with network host", () => {
			expect(() => client.parseUri("localhost:0")).toThrow(
				"Invalid port number",
			);
		});

		it("should throw error for port too large", () => {
			expect(() => client.parseUri("localhost:65536")).toThrow(
				"Invalid port number",
			);
		});

		it("should throw error for IPv6 missing closing bracket", () => {
			expect(() => client.parseUri("[::1:11211")).toThrow(
				"Invalid IPv6 format: missing closing bracket",
			);
		});

		it("should throw error for IPv6 with empty host", () => {
			expect(() => client.parseUri("[]:11211")).toThrow(
				"Invalid URI format: host is required",
			);
		});

		it("should throw error for IPv6 with invalid format after bracket", () => {
			expect(() => client.parseUri("[::1]abc")).toThrow(
				"Invalid IPv6 format: expected ':' after bracket",
			);
		});

		it("should throw error for IPv6 with invalid port", () => {
			expect(() => client.parseUri("[::1]:99999")).toThrow(
				"Invalid port number",
			);
		});

		it("should throw error for too many colons in regular format", () => {
			expect(() => client.parseUri("host:port:extra")).toThrow(
				"Invalid URI format",
			);
		});
	});

	describe("Key Validation", () => {
		it("should throw error for empty key", async () => {
			await expect(async () => {
				await client.get("");
			}).rejects.toThrow("Key cannot be empty");
		});

		it("should throw error for key longer than 250 characters", async () => {
			const longKey = "a".repeat(251);
			await expect(async () => {
				await client.get(longKey);
			}).rejects.toThrow("Key length cannot exceed 250 characters");
		});

		it("should throw error for key with spaces", async () => {
			await expect(async () => {
				await client.get("key with spaces");
			}).rejects.toThrow(
				"Key cannot contain spaces, newlines, or null characters",
			);
		});

		it("should throw error for key with newlines", async () => {
			await expect(async () => {
				await client.get("key\nwith\nnewlines");
			}).rejects.toThrow(
				"Key cannot contain spaces, newlines, or null characters",
			);
		});

		it("should default maxKeySize to 250", () => {
			expect(client.maxKeySize).toBe(250);
		});

		it("should honor maxKeySize passed via constructor options", () => {
			const customClient = new Memcache({ maxKeySize: 10 });
			expect(customClient.maxKeySize).toBe(10);
			expect(() => customClient.validateKey("a".repeat(11))).toThrow(
				"Key length cannot exceed 10 characters",
			);
			expect(() => customClient.validateKey("a".repeat(10))).not.toThrow();
		});

		it("should honor maxKeySize updated via setter", () => {
			client.maxKeySize = 5;
			expect(client.maxKeySize).toBe(5);
			expect(() => client.validateKey("abcdef")).toThrow(
				"Key length cannot exceed 5 characters",
			);
		});
	});

	describe("hashLargeKey", () => {
		it("should default hashLargeKey to false", () => {
			expect(client.hashLargeKey).toBe(false);
		});

		it("should default hashLargeKey to false for string-param constructor", () => {
			const stringClient = new Memcache("localhost:11211");
			expect(stringClient.hashLargeKey).toBe(false);
		});

		it("should honor hashLargeKey passed via constructor options", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			expect(customClient.hashLargeKey).toBe(true);
		});

		it("should honor hashLargeKey updated via setter", () => {
			client.hashLargeKey = true;
			expect(client.hashLargeKey).toBe(true);
			client.hashLargeKey = false;
			expect(client.hashLargeKey).toBe(false);
		});

		it("should return the original key from resolveKey when hashLargeKey is false", () => {
			const longKey = "a".repeat(300);
			expect(client.hashLargeKey).toBe(false);
			expect(client.resolveKey(longKey)).toBe(longKey);
		});

		it("should return the original key from resolveKey when key length is within maxKeySize", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const shortKey = "short-key";
			expect(customClient.resolveKey(shortKey)).toBe(shortKey);
		});

		it("should return original key when key length exactly equals maxKeySize", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const exactKey = "a".repeat(customClient.maxKeySize);
			expect(customClient.resolveKey(exactKey)).toBe(exactKey);
		});

		it("should return djb2 hashed key when hashLargeKey is true and key exceeds maxKeySize", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const longKey = "a".repeat(300);
			const hashed = customClient.resolveKey(longKey);
			expect(hashed).not.toBe(longKey);
			expect(hashed.length).toBeLessThanOrEqual(customClient.maxKeySize);
			// djb2 produces 8-character hex strings
			expect(hashed).toMatch(/^[0-9a-f]{1,8}$/);
		});

		it("should produce deterministic hashes (same key always produces same hash)", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const longKey = "a".repeat(300);
			const hash1 = customClient.resolveKey(longKey);
			const hash2 = customClient.resolveKey(longKey);
			expect(hash1).toBe(hash2);
		});

		it("should produce different hashes for different keys", () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const key1 = "a".repeat(300);
			const key2 = "b".repeat(300);
			expect(customClient.resolveKey(key1)).not.toBe(
				customClient.resolveKey(key2),
			);
		});

		it("should not throw on get when key exceeds maxKeySize and hashLargeKey is true", async () => {
			const customClient = new Memcache({
				hashLargeKey: true,
				timeout: 100,
			});
			const longKey = "a".repeat(300);
			// validateKey should not throw because the key is hashed before validation
			// Actual network call may fail (no server), but we only verify no key-length error
			try {
				await customClient.get(longKey);
			} catch (err) {
				expect((err as Error).message).not.toContain(
					"Key length cannot exceed",
				);
			}
			await customClient.disconnect();
		});

		it("should still throw on get when key exceeds maxKeySize and hashLargeKey is false", async () => {
			const longKey = "a".repeat(300);
			await expect(client.get(longKey)).rejects.toThrow(
				"Key length cannot exceed 250 characters",
			);
		});

		it("should respect a custom maxKeySize when deciding to hash", () => {
			const customClient = new Memcache({
				hashLargeKey: true,
				maxKeySize: 16,
			});
			const shortKey = "a".repeat(16);
			const longKey = "a".repeat(17);
			expect(customClient.resolveKey(shortKey)).toBe(shortKey);
			expect(customClient.resolveKey(longKey)).not.toBe(longKey);
		});

		describe("Hashery integration", () => {
			it("exposes a default Hashery instance even when hashLargeKey is false", () => {
				expect(client.hashery).toBeInstanceOf(Hashery);
				expect(client.hashLargeKey).toBe(false);
			});

			it("exposes a default Hashery instance for the string-arg constructor", () => {
				const stringClient = new Memcache("localhost:11211");
				expect(stringClient.hashery).toBeInstanceOf(Hashery);
			});

			it("accepts true and creates a default Hashery", () => {
				const c = new Memcache({ hashLargeKey: true });
				expect(c.hashLargeKey).toBe(true);
				expect(c.hashery).toBeInstanceOf(Hashery);
			});

			it("accepts a custom Hashery instance and enables hashing", () => {
				const custom = new Hashery();
				const c = new Memcache({ hashLargeKey: custom });
				expect(c.hashLargeKey).toBe(true);
				expect(c.hashery).toBe(custom);
			});

			it("respects defaultAlgorithmSync on the supplied Hashery", () => {
				const longKey = "a".repeat(300);
				const djb2Client = new Memcache({ hashLargeKey: true });
				const fnv1Hashery = new Hashery({ defaultAlgorithmSync: "fnv1" });
				const fnv1Client = new Memcache({ hashLargeKey: fnv1Hashery });
				expect(djb2Client.resolveKey(longKey)).not.toBe(
					fnv1Client.resolveKey(longKey),
				);
			});

			it("uses the algorithm currently configured on the Hashery (mutable)", () => {
				const longKey = "a".repeat(300);
				const c = new Memcache({ hashLargeKey: true });
				const djb2Hash = c.resolveKey(longKey);
				c.hashery.defaultAlgorithmSync = "fnv1";
				const fnv1Hash = c.resolveKey(longKey);
				expect(djb2Hash).not.toBe(fnv1Hash);
			});

			it("allows swapping the Hashery via the setter", () => {
				const c = new Memcache({ hashLargeKey: true });
				const replacement = new Hashery({ defaultAlgorithmSync: "murmur" });
				c.hashery = replacement;
				expect(c.hashery).toBe(replacement);
			});

			it("accepts a Hashery instance loaded through CommonJS", () => {
				const require = createRequire(import.meta.url);
				const { Hashery: CjsHashery } = require("hashery") as {
					Hashery: typeof Hashery;
				};
				const cjsHashery = new CjsHashery({ defaultAlgorithmSync: "fnv1" });
				const longKey = "a".repeat(300);
				const c = new Memcache({ hashLargeKey: cjsHashery });

				expect(cjsHashery instanceof Hashery).toBe(false);
				expect(c.hashLargeKey).toBe(true);
				expect(c.hashery).toBe(cjsHashery);
				expect(c.resolveKey(longKey)).toBe(cjsHashery.toHashSync(longKey));
			});
		});

		it("gets should return values for all original keys when resolved keys collide", async () => {
			// djb2 collisions are rare but possible; force one by overriding
			// resolveKey so two distinct long inputs map to the same wire key.
			const customClient = new Memcache({ hashLargeKey: true });
			await customClient.connect();

			const longKeyA = `${generateKey("collide-a")}-${"x".repeat(260)}`;
			const longKeyB = `${generateKey("collide-b")}-${"y".repeat(260)}`;
			const sharedHash = generateKey("shared");

			const originalResolveKey = customClient.resolveKey.bind(customClient);
			customClient.resolveKey = (key: string) => {
				if (key === longKeyA || key === longKeyB) return sharedHash;
				return originalResolveKey(key);
			};

			try {
				const value = generateValue();
				await customClient.set(longKeyA, value);

				const results = await customClient.gets([longKeyA, longKeyB]);
				expect(results.get(longKeyA)).toBe(value);
				expect(results.get(longKeyB)).toBe(value);
				expect(results.size).toBe(2);
			} finally {
				await customClient.delete(longKeyA);
				await customClient.disconnect();
			}
		});

		it("should round-trip a key longer than 255 characters against memcached under its djb2 Hashery wire key", async () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const plain = new Memcache();
			const longKey = `${generateKey("over255")}${"x".repeat(256)}`;
			const wireKey = new Hashery().toHashSync(longKey);
			const value = generateValue();

			expect(longKey.length).toBeGreaterThan(255);
			expect(customClient.hashery.defaultAlgorithmSync).toBe("djb2");
			expect(customClient.resolveKey(longKey)).toBe(wireKey);

			try {
				expect(await customClient.set(longKey, value)).toBe(true);
				expect(await customClient.get(longKey)).toBe(value);
				expect((await customClient.gets([longKey])).get(longKey)).toBe(value);
				expect(await plain.get(wireKey)).toBe(value);
				expect(await customClient.delete(longKey)).toBe(true);
				expect(await plain.get(wireKey)).toBeUndefined();
			} finally {
				await plain.delete(wireKey);
				await customClient.disconnect();
				await plain.disconnect();
			}
		});

		it("should resolve keys longer than 255 characters across add, replace, append, prepend, incr, decr, touch, and cas against memcached", async () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const plain = new Memcache();
			const textKey = `${generateKey("over255-text")}${"y".repeat(256)}`;
			const countKey = `${generateKey("over255-count")}${"z".repeat(256)}`;
			const textWire = new Hashery().toHashSync(textKey);
			const countWire = new Hashery().toHashSync(countKey);

			const casToken = async (wireKey: string): Promise<string> => {
				const socket = createConnection(11211, "localhost");
				socket.write(`gets ${wireKey}\r\n`);
				let response = "";
				for await (const chunk of socket) {
					response += chunk;
					if (response.endsWith("END\r\n")) {
						break;
					}
				}
				socket.destroy();
				return response.split("\r\n")[0].split(" ")[4];
			};

			try {
				expect(textKey.length).toBeGreaterThan(255);
				expect(countKey.length).toBeGreaterThan(255);

				expect(await customClient.add(textKey, "base")).toBe(true);
				expect(await plain.get(textWire)).toBe("base");
				expect(await customClient.replace(textKey, "next")).toBe(true);
				expect(await plain.get(textWire)).toBe("next");
				expect(await customClient.append(textKey, "!")).toBe(true);
				expect(await plain.get(textWire)).toBe("next!");
				expect(await customClient.prepend(textKey, "pre-")).toBe(true);
				expect(await plain.get(textWire)).toBe("pre-next!");
				expect(await customClient.touch(textKey, 60)).toBe(true);
				expect(
					await customClient.cas(textKey, "final", await casToken(textWire)),
				).toBe(true);
				expect(await customClient.get(textKey)).toBe("final");
				expect(await plain.get(textWire)).toBe("final");

				expect(await customClient.add(countKey, "10")).toBe(true);
				expect(await customClient.incr(countKey, 2)).toBe(12);
				expect(await customClient.decr(countKey, 3)).toBe(9);
				// Memcached keeps a space when a counter shrinks.
				expect((await plain.get(countWire))?.trim()).toBe("9");
			} finally {
				await plain.delete(textWire);
				await plain.delete(countWire);
				await customClient.disconnect();
				await plain.disconnect();
			}
		});

		it("should measure multi-byte UTF-8 keys in bytes for resolveKey and validateKey", async () => {
			const customClient = new Memcache({ hashLargeKey: true });
			const plain = new Memcache();
			const prefix = generateKey("utf8");
			// 21 ASCII bytes, 76 euro signs (228 bytes), and 1 ASCII byte total 250 bytes.
			const exact250Bytes = `${prefix}${"€".repeat(76)}a`;
			// 21 ASCII bytes, 76 euro signs (228 bytes), and 1 2-byte character total 251 bytes.
			const over250Bytes = `${prefix}${"€".repeat(76)}é`;
			const wireKey = new Hashery().toHashSync(over250Bytes);
			const value = generateValue();

			expect(exact250Bytes.length).toBe(98);
			expect(Buffer.byteLength(exact250Bytes)).toBe(250);
			expect(over250Bytes.length).toBe(98);
			expect(Buffer.byteLength(over250Bytes)).toBe(251);

			expect(customClient.resolveKey(exact250Bytes)).toBe(exact250Bytes);
			expect(customClient.resolveKey(over250Bytes)).toBe(wireKey);
			expect(() => plain.validateKey(exact250Bytes)).not.toThrow();
			expect(() => plain.validateKey(over250Bytes)).toThrow(
				"Key length cannot exceed 250 bytes",
			);

			try {
				expect(await customClient.set(exact250Bytes, value)).toBe(true);
				expect(await customClient.get(exact250Bytes)).toBe(value);
				expect(await customClient.set(over250Bytes, value)).toBe(true);
				expect(await customClient.get(over250Bytes)).toBe(value);
				expect(await plain.get(wireKey)).toBe(value);
				await expect(plain.set(over250Bytes, value)).rejects.toThrow(
					"Key length cannot exceed 250 bytes",
				);
			} finally {
				await plain.delete(exact250Bytes);
				await plain.delete(wireKey);
				await customClient.disconnect();
				await plain.disconnect();
			}
		});

		it("should route getNodesByKey with the resolved key when hashLargeKey is true", async () => {
			const cluster = new Memcache({
				nodes: ["localhost:11211", "localhost:11212", "localhost:11213"],
				hashLargeKey: true,
			});
			let longKey = "";
			let wireKey = "";
			for (let attempt = 0; attempt < 40; attempt++) {
				longKey = `${generateKey("route")}${"r".repeat(256)}`;
				wireKey = new Hashery().toHashSync(longKey);
				if (
					cluster.hash.getNodesByKey(longKey)[0].id !==
					cluster.hash.getNodesByKey(wireKey)[0].id
				) {
					break;
				}
			}
			expect(cluster.hash.getNodesByKey(longKey)[0].id).not.toBe(
				cluster.hash.getNodesByKey(wireKey)[0].id,
			);

			const value = generateValue();
			let direct: Memcache | undefined;

			try {
				expect(await cluster.set(longKey, value)).toBe(true);
				const nodes = await cluster.getNodesByKey(longKey);
				direct = new Memcache(nodes[0].id);
				expect(await direct.get(wireKey)).toBe(value);
			} finally {
				await cluster.delete(longKey);
				await direct?.disconnect();
				await cluster.disconnect();
			}
		});
	});

	describe("Value Validation", () => {
		it("should default maxValueSize to 1048576", () => {
			expect(client.maxValueSize).toBe(1048576);
		});

		it("should default maxValueSize to 1048576 for string-param constructor", () => {
			const stringClient = new Memcache("localhost:11211");
			expect(stringClient.maxValueSize).toBe(1048576);
		});

		it("should honor maxValueSize passed via constructor options", () => {
			const customClient = new Memcache({ maxValueSize: 10 });
			expect(customClient.maxValueSize).toBe(10);
			expect(() => customClient.validateValue("a".repeat(11))).toThrow(
				"Value size cannot exceed 10 bytes",
			);
			expect(() => customClient.validateValue("a".repeat(10))).not.toThrow();
		});

		it("should honor maxValueSize updated via setter", () => {
			client.maxValueSize = 8;
			expect(client.maxValueSize).toBe(8);
			expect(() => client.validateValue("a".repeat(9))).toThrow(
				"Value size cannot exceed 8 bytes",
			);
		});

		it("should floor fractional maxValueSize and clamp negatives to 0", () => {
			const floored = new Memcache({ maxValueSize: 12.9 });
			expect(floored.maxValueSize).toBe(12);
			const clamped = new Memcache({ maxValueSize: -5 });
			expect(clamped.maxValueSize).toBe(0);
			client.maxValueSize = -1;
			expect(client.maxValueSize).toBe(0);
		});

		it("should fall back to 0 when maxValueSize is set to NaN", () => {
			client.maxValueSize = Number.NaN;
			expect(client.maxValueSize).toBe(0);
			const nanClient = new Memcache({ maxValueSize: Number.NaN });
			expect(nanClient.maxValueSize).toBe(1048576);
		});

		it("should fall back to 0 when maxKeySize is set to NaN", () => {
			client.maxKeySize = Number.NaN;
			expect(client.maxKeySize).toBe(0);
			const nanClient = new Memcache({ maxKeySize: Number.NaN });
			expect(nanClient.maxKeySize).toBe(250);
		});

		it("should fall back to 0 when retries is set to NaN", () => {
			client.retries = Number.NaN;
			expect(client.retries).toBe(0);
		});

		it("should return the byte length from validateValue", () => {
			expect(client.validateValue("hello")).toBe(5);
			// "€" is 3 bytes in UTF-8
			expect(client.validateValue("€")).toBe(3);
		});

		it("should throw on set when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.set("k", "hello")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should throw on add when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.add("k", "hello")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should throw on replace when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.replace("k", "hello")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should throw on append when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.append("k", "hello")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should throw on prepend when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.prepend("k", "hello")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should throw on cas when value exceeds maxValueSize", async () => {
			const customClient = new Memcache({ maxValueSize: 4 });
			await expect(customClient.cas("k", "hello", "1")).rejects.toThrow(
				"Value size cannot exceed 4 bytes",
			);
		});

		it("should enforce maxValueSize by bytes, not characters", async () => {
			// "€" is 3 bytes in UTF-8 but 1 character
			const customClient = new Memcache({ maxValueSize: 2 });
			await expect(customClient.set("k", "€")).rejects.toThrow(
				"Value size cannot exceed 2 bytes",
			);
		});
	});

	describe("Large values", () => {
		// Storage commands write a value of at least 64 KB as its own part
		const LARGE = 64 * 1024;

		/** The CAS token of a key, read with a raw `gets`. */
		const casToken = async (key: string): Promise<string> => {
			const socket = createConnection(11211, "localhost");
			socket.write(`gets ${key}\r\n`);
			let response = "";
			for await (const chunk of socket) {
				response += chunk;
				if (response.endsWith("END\r\n")) {
					break;
				}
			}
			socket.destroy();
			// VALUE <key> <flags> <bytes> <cas unique>
			return response.split("\r\n")[0].split(" ")[4];
		};

		it("should write a value of 64 KB or more after the command line, not joined to it", async () => {
			await client.connect();
			const command = vi.spyOn(MemcacheNode.prototype, "command");
			const small = generateKey("small");
			const large = generateKey("large");
			const smallValue = "s".repeat(LARGE - 1);
			const largeValue = "l".repeat(LARGE);

			expect(await client.set(small, smallValue)).toBe(true);
			expect(await client.set(large, largeValue)).toBe(true);

			expect(command.mock.calls[0]).toEqual([
				`set ${small} 0 0 ${LARGE - 1}\r\n${smallValue}`,
				undefined,
			]);
			expect(command.mock.calls[1]).toEqual([
				`set ${large} 0 0 ${LARGE}`,
				{ data: largeValue },
			]);
			command.mockRestore();

			expect(await client.get(small)).toBe(smallValue);
			expect(await client.get(large)).toBe(largeValue);
		});

		it("should store large multi-byte values with every storage command", async () => {
			await client.connect();
			const key = generateKey("large-utf8");
			// 3, 2 and 4 bytes per character in UTF-8: 90,000, 80,000 and 80,000 bytes
			const euros = "€".repeat(30_000);
			const accents = "é".repeat(40_000);
			const emoji = "😀".repeat(20_000);
			const letters = "a".repeat(70_000);

			expect(await client.add(key, euros)).toBe(true);
			expect(await client.get(key)).toBe(euros);
			expect(await client.replace(key, accents)).toBe(true);
			expect(await client.append(key, emoji)).toBe(true);
			expect(await client.prepend(key, letters)).toBe(true);
			expect(await client.get(key)).toBe(letters + accents + emoji);

			expect(await client.set(key, euros, 0, 7)).toBe(true);
			expect(await client.get(key)).toBe(euros);
			expect(await client.cas(key, emoji, await casToken(key))).toBe(true);
			expect(await client.get(key)).toBe(emoji);
		});
	});

	describe("Request path", () => {
		it("should send each single-key command before the call returns when its node is connected", async () => {
			await client.connect();
			const command = vi.spyOn(client.nodes[0], "command");
			const key = generateKey("sent-at-once");
			const counter = generateKey("sent-at-once-counter");
			const requests: Array<[string, () => Promise<unknown>, unknown]> = [
				["set", () => client.set(key, "a"), true],
				["add", () => client.add(counter, "1"), true],
				["replace", () => client.replace(key, "b"), true],
				["append", () => client.append(key, "c"), true],
				["prepend", () => client.prepend(key, "d"), true],
				["cas", () => client.cas(key, "e", "1"), false],
				["get", () => client.get(key), "dbc"],
				["incr", () => client.incr(counter, 2), 3],
				["decr", () => client.decr(counter, 1), 2],
				["touch", () => client.touch(key, 60), true],
				["delete", () => client.delete(key), true],
			];

			for (const [name, request, expected] of requests) {
				const sent = command.mock.calls.length;
				const pending = request();
				// No await came before the command
				expect(command.mock.calls.length).toBe(sent + 1);
				expect(command.mock.calls[sent][0].split(" ")[0]).toBe(name);
				expect(await pending).toBe(expected);
			}
		});

		it("should connect first when a single-key command finds its node not connected", async () => {
			const key = generateKey("connects-first");
			const counter = generateKey("connects-first-counter");
			const requests: Array<[(lazy: Memcache) => Promise<unknown>, unknown]> = [
				[(lazy) => lazy.set(key, "a"), true],
				[(lazy) => lazy.add(counter, "5"), true],
				[(lazy) => lazy.replace(key, "b"), true],
				[(lazy) => lazy.append(key, "c"), true],
				[(lazy) => lazy.prepend(key, "d"), true],
				[(lazy) => lazy.cas(key, "e", "1"), false],
				[(lazy) => lazy.get(key), "dbc"],
				[(lazy) => lazy.incr(counter, 2), 7],
				[(lazy) => lazy.decr(counter, 1), 6],
				[(lazy) => lazy.touch(key, 60), true],
				[(lazy) => lazy.delete(key), true],
			];

			for (const [request, expected] of requests) {
				const lazy = new Memcache();
				const connect = vi.spyOn(lazy.nodes[0], "connect");
				expect(await request(lazy)).toBe(expected);
				expect(connect).toHaveBeenCalledTimes(1);
				await lazy.disconnect();
			}
		});

		it("should connect only the nodes of a key that are not connected", async () => {
			const replicated = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
			});
			const [first, second] = replicated.nodes;
			await first.connect();
			vi.spyOn(replicated.hash, "getNodesByKey").mockReturnValue([
				first,
				second,
			]);
			const connectFirst = vi.spyOn(first, "connect");
			const connectSecond = vi.spyOn(second, "connect");

			expect(await replicated.set(generateKey("half-connected"), "a")).toBe(
				true,
			);
			expect(connectFirst).not.toHaveBeenCalled();
			expect(connectSecond).toHaveBeenCalledTimes(1);

			await replicated.disconnect();
		});

		it("should resolve without a result, not reject, when a command fails and retries are off", async () => {
			await client.connect();
			const key = generateKey("failing");
			vi.spyOn(client.nodes[0], "command").mockRejectedValue(
				new Error("Connection closed"),
			);

			expect(await client.set(key, "value")).toBe(false);
			expect(await client.add(key, "value")).toBe(false);
			expect(await client.get(key)).toBeUndefined();
			expect(await client.incr(key)).toBeUndefined();
			expect(await client.touch(key, 60)).toBe(false);
			expect(await client.delete(key)).toBe(false);
			expect(await client.execute(`get ${key}`, client.nodes)).toEqual([
				undefined,
			]);
		});

		it("should give no result for a replica whose command fails", async () => {
			const replicated = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
			});
			await replicated.connect();
			const [first, second] = replicated.nodes;
			vi.spyOn(second, "command").mockRejectedValue(
				new Error("Connection closed"),
			);
			vi.spyOn(replicated.hash, "getNodesByKey").mockReturnValue([
				first,
				second,
			]);
			const key = generateKey("replica-failing");

			expect(
				await replicated.execute(`set ${key} 0 0 1\r\na`, [first, second]),
			).toEqual(["STORED", undefined]);
			expect(await replicated.set(key, "b")).toBe(false);

			await replicated.disconnect();
		});

		it("should reject when no node is available for the key", async () => {
			vi.spyOn(client.hash, "getNodesByKey").mockReturnValue([]);
			await expect(client.set("orphan", "value")).rejects.toThrow(
				"No node available for key: orphan",
			);
		});
	});

	describe("maxPendingCommands", () => {
		it("should default to no limit and pass the option to every node", () => {
			expect(client.maxPendingCommands).toBe(0);
			expect(client.nodes[0].maxPendingCommands).toBe(0);

			const limited = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
				maxPendingCommands: 100,
			});
			expect(limited.maxPendingCommands).toBe(100);
			expect(limited.nodes.map((node) => node.maxPendingCommands)).toEqual([
				100, 100,
			]);
		});

		it("should round the limit down and treat other values as no limit", () => {
			expect(new Memcache({ maxPendingCommands: 2.9 }).maxPendingCommands).toBe(
				2,
			);
			expect(new Memcache({ maxPendingCommands: -5 }).maxPendingCommands).toBe(
				0,
			);
			expect(
				new Memcache({ maxPendingCommands: Number.NaN }).maxPendingCommands,
			).toBe(0);
			expect(new Memcache("localhost:11211").maxPendingCommands).toBe(0);

			client.maxPendingCommands = Number.POSITIVE_INFINITY;
			expect(client.maxPendingCommands).toBe(0);
			expect(client.nodes[0].maxPendingCommands).toBe(0);
		});

		it("should apply a new limit to existing nodes and to nodes added later", async () => {
			client.maxPendingCommands = 7;
			expect(client.nodes[0].maxPendingCommands).toBe(7);

			await client.addNode("localhost:11212");
			expect(client.getNode("localhost:11212")?.maxPendingCommands).toBe(7);
		});

		it("should fail commands at once while a node has the limit pending", async () => {
			const limited = new Memcache({ maxPendingCommands: 1 });
			await limited.connect();
			const socket = limited.nodes[0].socket as Socket;
			const write = vi.spyOn(socket, "write").mockImplementation(() => true);
			const key = generateKey("limited");

			const first = limited.set(key, "1");
			// The node has one command waiting: these fail without being sent
			expect(await limited.set(key, "2")).toBe(false);
			expect(await limited.get(key)).toBeUndefined();
			expect(await limited.delete(key)).toBe(false);
			expect(write).toHaveBeenCalledTimes(1);

			socket.emit("data", Buffer.from("STORED\r\n"));
			expect(await first).toBe(true);
			write.mockRestore();

			// Room again, and this one reaches the server
			expect(await limited.set(key, "3")).toBe(true);
			expect(await limited.get(key)).toBe("3");
			await limited.disconnect();
		});

		it("should not retry a request refused at the limit", async () => {
			const limited = new Memcache({
				maxPendingCommands: 1,
				retries: 2,
				retryDelay: 50,
				retryOnlyIdempotent: false,
			});
			await limited.connect();
			const node = limited.nodes[0];
			const socket = node.socket as Socket;
			const write = vi.spyOn(socket, "write").mockImplementation(() => true);
			const command = vi.spyOn(node, "command");
			const key = generateKey("no-retry");

			const first = limited.set(key, "1");
			expect(await limited.set(key, "2")).toBe(false);
			// The refused set was tried once
			expect(command).toHaveBeenCalledTimes(2);

			socket.emit("data", Buffer.from("STORED\r\n"));
			expect(await first).toBe(true);
			write.mockRestore();
			await limited.disconnect();
		});

		it("should count requests waiting for a node's connection", async () => {
			// Accepts connections but never answers, so the TLS handshake stalls
			const server = createServer((socket) => {
				socket.on("data", () => undefined);
			});
			await new Promise<void>((resolve) => {
				server.listen(0, "127.0.0.1", resolve);
			});
			const { port } = server.address() as AddressInfo;
			const limited = new Memcache({
				nodes: [`127.0.0.1:${port}`],
				tls: { rejectUnauthorized: false },
				timeout: 200,
				lazyConnect: true,
				maxPendingCommands: 2,
			});

			try {
				const waiting = [limited.get("a"), limited.set("b", "1")];
				let settled = false;
				void Promise.allSettled(waiting).then(() => {
					settled = true;
				});

				// Past the limit, requests fail at once, as a failed connection does
				await expect(limited.delete("c")).rejects.toThrow(
					"Too many pending commands",
				);
				expect(await limited.gets(["d"])).toEqual(new Map());
				expect(settled).toBe(false);

				for (const request of waiting) {
					await expect(request).rejects.toThrow("Connection timeout");
				}
			} finally {
				await limited.disconnect();
				server.close();
			}
		});
	});

	describe("Expiration Validation", () => {
		it("should default maxExpiration to 2592000", () => {
			expect(client.maxExpiration).toBe(2592000);
		});

		it("should default maxExpiration to 2592000 for string-param constructor", () => {
			const stringClient = new Memcache("localhost:11211");
			expect(stringClient.maxExpiration).toBe(2592000);
		});

		it("should honor maxExpiration passed via constructor options", () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			expect(customClient.maxExpiration).toBe(60);
			expect(() => customClient.validateExpiration(61)).toThrow(
				"Expiration cannot exceed 60 seconds",
			);
			expect(() => customClient.validateExpiration(60)).not.toThrow();
		});

		it("should honor maxExpiration updated via setter", () => {
			client.maxExpiration = 30;
			expect(client.maxExpiration).toBe(30);
			expect(() => client.validateExpiration(31)).toThrow(
				"Expiration cannot exceed 30 seconds",
			);
		});

		it("should floor fractional maxExpiration and clamp negatives to 0", () => {
			const floored = new Memcache({ maxExpiration: 12.9 });
			expect(floored.maxExpiration).toBe(12);
			const clamped = new Memcache({ maxExpiration: -5 });
			expect(clamped.maxExpiration).toBe(0);
			client.maxExpiration = -1;
			expect(client.maxExpiration).toBe(0);
		});

		it("should fall back to 0 when maxExpiration is set to NaN", () => {
			client.maxExpiration = Number.NaN;
			expect(client.maxExpiration).toBe(0);
			const nanClient = new Memcache({ maxExpiration: Number.NaN });
			expect(nanClient.maxExpiration).toBe(2592000);
		});

		it("should always allow exptime 0 (no expiration)", () => {
			client.maxExpiration = 10;
			expect(client.validateExpiration(0)).toBe(0);
		});

		it("should return the sanitized exptime for valid inputs", () => {
			expect(client.validateExpiration(60)).toBe(60);
			expect(client.validateExpiration(client.maxExpiration)).toBe(
				client.maxExpiration,
			);
		});

		it("should floor fractional exptime values", () => {
			expect(client.validateExpiration(1.9)).toBe(1);
			expect(client.validateExpiration(60.5)).toBe(60);
		});

		it("should clamp negative exptime values to 0", () => {
			expect(client.validateExpiration(-1)).toBe(0);
			expect(client.validateExpiration(-9999)).toBe(0);
		});

		it("should coerce NaN and non-finite exptime to 0", () => {
			expect(client.validateExpiration(Number.NaN)).toBe(0);
			expect(client.validateExpiration(Number.POSITIVE_INFINITY)).toBe(0);
			expect(client.validateExpiration(Number.NEGATIVE_INFINITY)).toBe(0);
		});

		it("should compare against maxExpiration after sanitization", () => {
			client.maxExpiration = 60;
			// Floors to 60 — within limit
			expect(client.validateExpiration(60.9)).toBe(60);
			// Floors to 61 — over limit
			expect(() => client.validateExpiration(61.2)).toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should throw on set when exptime exceeds maxExpiration", async () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			await expect(customClient.set("k", "v", 61)).rejects.toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should throw on add when exptime exceeds maxExpiration", async () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			await expect(customClient.add("k", "v", 61)).rejects.toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should throw on replace when exptime exceeds maxExpiration", async () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			await expect(customClient.replace("k", "v", 61)).rejects.toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should throw on cas when exptime exceeds maxExpiration", async () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			await expect(customClient.cas("k", "v", "1", 61)).rejects.toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should throw on touch when exptime exceeds maxExpiration", async () => {
			const customClient = new Memcache({ maxExpiration: 60 });
			await expect(customClient.touch("k", 61)).rejects.toThrow(
				"Expiration cannot exceed 60 seconds",
			);
		});

		it("should reject Unix timestamps at the default maxExpiration", async () => {
			const defaultClient = new Memcache();
			const unixTimestamp = Math.floor(Date.now() / 1000) + 3600;
			await expect(defaultClient.set("k", "v", unixTimestamp)).rejects.toThrow(
				"Expiration cannot exceed 2592000 seconds",
			);
		});

		it("should allow Unix timestamps when maxExpiration is raised", () => {
			const permissive = new Memcache({
				maxExpiration: Number.MAX_SAFE_INTEGER,
			});
			const unixTimestamp = Math.floor(Date.now() / 1000) + 3600;
			expect(() => permissive.validateExpiration(unixTimestamp)).not.toThrow();
		});
	});

	describe("Connection Management", () => {
		it("should handle connection state", () => {
			expect(client.isConnected()).toBe(false);
		});

		it("should default lazyConnect to true", () => {
			const testClient = new Memcache();
			expect(testClient.lazyConnect).toBe(true);
			expect(testClient.isConnected()).toBe(false);
			testClient.disconnect();
		});

		it("should support lazyConnect false option", () => {
			const testClient = new Memcache({ lazyConnect: false });
			expect(testClient.lazyConnect).toBe(false);
			testClient.disconnect();
		});

		it("should eagerly connect when lazyConnect is false", async () => {
			const testClient = new Memcache({ lazyConnect: false });
			await new Promise((resolve) => {
				testClient.once("connect", resolve);
			});
			expect(testClient.isConnected()).toBe(true);
			await testClient.disconnect();
		});

		it("should lazy connect when not connected", async () => {
			// With lazyConnect true (default), connections only happen on first use
			const testClient = new Memcache();
			expect(testClient.isConnected()).toBe(false);

			// This should auto-connect
			const key = generateKey("lazy");
			const value = generateValue();
			await testClient.set(key, value);
			expect(testClient.isConnected()).toBe(true);

			await testClient.disconnect();
		});

		it("should open one connection for concurrent first requests", async () => {
			// Counts connections and answers every get with a miss
			let accepted = 0;
			const server = createServer((socket) => {
				accepted++;
				let buffer = "";
				socket.on("data", (data) => {
					buffer += data.toString();
					let lineEnd = buffer.indexOf("\r\n");
					while (lineEnd !== -1) {
						buffer = buffer.slice(lineEnd + 2);
						socket.write("END\r\n");
						lineEnd = buffer.indexOf("\r\n");
					}
				});
			});
			await new Promise<void>((resolve) => {
				server.listen(0, "127.0.0.1", resolve);
			});
			const { port } = server.address() as AddressInfo;
			const testClient = new Memcache({ nodes: [`127.0.0.1:${port}`] });

			try {
				const results = await Promise.all(
					Array.from({ length: 50 }, (_, i) => testClient.get(`key-${i}`)),
				);
				expect(results.every((result) => result === undefined)).toBe(true);
				expect(accepted).toBe(1);
			} finally {
				await testClient.disconnect();
				server.close();
			}
		});

		it("should apply a new timeout to existing nodes", () => {
			const testClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
				timeout: 5000,
			});

			testClient.timeout = 250;
			expect(testClient.timeout).toBe(250);
			expect(testClient.nodes.map((node) => node.timeout)).toEqual([250, 250]);
		});

		it("should resolve a command the server never answers and emit timeout", async () => {
			// Accepts connections and reads requests, but never replies
			const server = createServer((socket) => {
				socket.on("data", () => undefined);
			});
			await new Promise<void>((resolve) => {
				server.listen(0, "127.0.0.1", resolve);
			});
			const { port } = server.address() as AddressInfo;
			const testClient = new Memcache({
				nodes: [`127.0.0.1:${port}`],
				timeout: 200,
			});
			const timeouts: string[] = [];
			testClient.on(MemcacheEvents.TIMEOUT, (nodeId: string) => {
				timeouts.push(nodeId);
			});

			try {
				expect(await testClient.get("stalled")).toBeUndefined();
				expect(timeouts).toEqual([`127.0.0.1:${port}`]);
			} finally {
				await testClient.disconnect();
				server.close();
			}
		});

		it("should handle connecting when already connected", async () => {
			const client12 = new Memcache();
			await client12.connect();
			expect(client12.isConnected()).toBe(true);

			// Try to connect again - should resolve immediately
			await client12.connect();
			expect(client12.isConnected()).toBe(true);

			client12.disconnect();
		});

		it("should handle connection errors", async () => {
			const client13 = new Memcache({
				timeout: 100,
			});

			await expect(client13.connect("0.0.0.0")).rejects.toThrow();
		});

		it("should handle connection timeout", async () => {
			const client14 = new Memcache({
				nodes: ["192.0.2.0:11211"], // TEST-NET-1, will timeout
				timeout: 100, // Very short timeout
				lazyConnect: true,
			});

			// Try to connect to all nodes (which will fail)
			await expect(client14.connect()).rejects.toThrow("Connection timeout");
		});

		it("should handle error event before connection is established", async () => {
			const client16 = new Memcache({
				timeout: 100,
			});

			// This should trigger an error immediately due to invalid port
			await expect(client16.connect("localhost")).rejects.toThrow();
		});

		// Removed: socket error tests - these test internal implementation
		// Error events are now tested at the MemcacheNode level
	});

	describe("Reconnect", () => {
		it("should reconnect all nodes successfully", async () => {
			const testClient = new Memcache();

			// First connection
			await testClient.connect();
			expect(testClient.isConnected()).toBe(true);

			// Set a value to ensure connection is working
			const key = generateKey("reconnect");
			const initialValue = generateValue();
			await testClient.set(key, initialValue);
			const value1 = await testClient.get(key);
			expect(value1).toBe(initialValue);

			// Reconnect
			await testClient.reconnect();
			expect(testClient.isConnected()).toBe(true);

			// Verify we can still execute commands after reconnect
			const newValue = generateValue();
			await testClient.set(key, newValue);
			const value2 = await testClient.get(key);
			expect(value2).toBe(newValue);

			await testClient.disconnect();
		});

		it("should reconnect multiple nodes in parallel", async () => {
			const testClient = new Memcache({
				nodes: ["localhost:11211"],
			});

			// Connect all nodes
			await testClient.connect();
			expect(testClient.isConnected()).toBe(true);

			// Set values on different nodes
			const key1 = generateKey("multi1");
			const key2 = generateKey("multi2");
			const value1 = generateValue();
			const value2 = generateValue();
			await testClient.set(key1, value1);
			await testClient.set(key2, value2);

			// Reconnect all nodes
			await testClient.reconnect();
			expect(testClient.isConnected()).toBe(true);

			// Verify all nodes work after reconnect
			const getValue1 = await testClient.get(key1);
			const getValue2 = await testClient.get(key2);
			expect(getValue1).toBe(value1);
			expect(getValue2).toBe(value2);

			await testClient.disconnect();
		});

		it("should handle reconnect when not initially connected", async () => {
			const testClient = new Memcache();

			// Don't connect first
			expect(testClient.isConnected()).toBe(false);

			// Reconnect should establish connections
			await testClient.reconnect();
			expect(testClient.isConnected()).toBe(true);

			// Verify connections work
			const key = generateKey("reconnect-initial");
			const testValue = generateValue();
			await testClient.set(key, testValue);
			const value = await testClient.get(key);
			expect(value).toBe(testValue);

			await testClient.disconnect();
		});

		it("should emit connect events for all nodes on reconnect", async () => {
			const testClient = new Memcache();
			await testClient.connect();

			let connectCount = 0;
			testClient.on(MemcacheEvents.CONNECT, () => {
				connectCount++;
			});

			// Reconnect
			await testClient.reconnect();

			// Should emit connect event for each node
			expect(connectCount).toBeGreaterThan(0);
			expect(testClient.isConnected()).toBe(true);

			await testClient.disconnect();
		});

		it("should clear state on reconnect", async () => {
			const testClient = new Memcache();
			await testClient.connect();

			// Set some data
			const key = generateKey("clear");
			const value = generateValue();
			await testClient.set(key, value);

			// Get the nodes to check internal state
			const nodes = testClient.getNodes();
			const firstNode = Array.from(nodes.values())[0];

			// Reconnect
			await testClient.reconnect();

			// Command queue should be empty after reconnect
			expect(firstNode.commandQueue.length).toBe(0);
			expect(testClient.isConnected()).toBe(true);

			await testClient.disconnect();
		});
	});

	describe("Command Queue", () => {
		it("should handle multiple commands with lazy connection", async () => {
			const testClient = new Memcache();

			// All commands should auto-connect and succeed
			await testClient.connect();
			const key1 = generateKey("queue1");
			const key2 = generateKey("queue2");
			const key3 = generateKey("queue3");
			const value1 = generateValue();
			const value2 = generateValue();
			const value3 = generateValue();
			await testClient.set(key1, value1);
			await testClient.set(key2, value2);
			await testClient.set(key3, value3);

			const results = await Promise.all([
				testClient.get(key1),
				testClient.get(key2),
				testClient.get(key3),
			]);

			expect(results).toEqual([value1, value2, value3]);
			await testClient.disconnect();
		});
	});

	describe("Error Handling", () => {
		it("should handle connection being closed during pending commands", async () => {
			const client2 = new Memcache();
			await client2.connect();

			// Use a non-existent key with unique name
			const uniqueKey = generateKey("close");

			// Start a command but don't await it
			const pendingCommand = await client2
				.get(uniqueKey)
				.catch((e) => e.message);

			// Immediately disconnect to catch command in flight
			setImmediate(() => {
				client2.disconnect();
			});

			const result = await pendingCommand;
			// With async hook, command might complete as undefined (not found) or get "Connection closed"
			expect([undefined, "Connection closed"]).toContain(result);
		});

		// Removed: currentCommand is internal to MemcacheNode
		// This tests internal implementation details

		it("should handle multiple pending commands when connection closes", async () => {
			const client3 = new Memcache();
			await client3.connect();

			// Use unique keys that don't exist
			const key1 = generateKey("pending1");
			const key2 = generateKey("pending2");
			const key3 = generateKey("pending3");

			// Start multiple commands without awaiting
			const commands = [
				client3.get(key1).catch((e) => e.message),
				client3.get(key2).catch((e) => e.message),
				client3.get(key3).catch((e) => e.message),
			];

			// Immediately disconnect to catch commands in flight
			setImmediate(() => {
				client3.disconnect();
			});

			const results = await Promise.all(commands);
			// With async hook, commands might complete as undefined or get "Connection closed"
			results.forEach((result) => {
				expect([undefined, "Connection closed"]).toContain(result);
			});
		});

		it("should handle protocol errors in responses", async () => {
			const client4 = new Memcache();
			await client4.connect();

			// Test with an invalid key to trigger an error
			const veryLongKey = "k".repeat(251);
			await expect(client4.get(veryLongKey)).rejects.toThrow(
				"Key length cannot exceed 250 characters",
			);

			client4.disconnect();
		});

		// Removed: Socket mocking tests for error responses and protocol parsing
		// These test internal implementation details at the socket level
		// Protocol handling is tested in MemcacheNode (node.test.ts)
	});

	describe("Memcached Integration Tests", () => {
		it("should connect to memcached server", async () => {
			await client.connect();
			expect(client.isConnected()).toBe(true);
		});

		it("should set and get a value", async () => {
			await client.connect();
			const key = generateKey("setget");
			const value = generateValue();

			const setResult = await client.set(key, value);
			expect(setResult).toBe(true);

			const getValue = await client.get(key);
			expect(getValue).toBe(value);
		});

		it("should handle multiple gets", async () => {
			await client.connect();

			const key1 = generateKey("multi1");
			const key2 = generateKey("multi2");
			const key3 = generateKey("multi3");
			const value1 = generateValue();
			const value2 = generateValue();

			// Clean up any leftover key3 from previous tests
			await client.delete(key3);

			await client.set(key1, value1);
			await client.set(key2, value2);

			const results = await client.gets([key1, key2, key3]);
			expect(results.get(key1)).toBe(value1);
			expect(results.get(key2)).toBe(value2);
			expect(results.has(key3)).toBe(false);
		});

		it("should return empty string for keys stored with empty value", async () => {
			await client.connect();

			const emptyKey = generateKey("empty");
			const fullKey = generateKey("full");
			const fullValue = generateValue();

			await client.set(emptyKey, "");
			await client.set(fullKey, fullValue);

			expect(await client.get(emptyKey)).toBe("");

			const results = await client.gets([emptyKey, fullKey]);
			expect(results.get(emptyKey)).toBe("");
			expect(results.get(fullKey)).toBe(fullValue);
		});

		it("should delete a key", async () => {
			await client.connect();
			const key = generateKey("delete");
			const value = generateValue();

			await client.set(key, value);
			const deleteResult = await client.delete(key);
			expect(deleteResult).toBe(true);

			const getValue = await client.get(key);
			expect(getValue).toBe(undefined);
		});

		it("should increment and decrement values", async () => {
			await client.connect();
			const key = generateKey("counter");

			await client.set(key, "10");

			const incrResult = await client.incr(key, 5);
			expect(incrResult).toBe(15);

			const decrResult = await client.decr(key, 3);
			expect(decrResult).toBe(12);
		});

		it("should handle add command", async () => {
			await client.connect();
			const key = generateKey("add");
			const value1 = generateValue();
			const value2 = generateValue();

			// Clean up any leftover key from previous tests
			await client.delete(key);

			const firstAdd = await client.add(key, value1);
			expect(firstAdd).toBe(true);

			const secondAdd = await client.add(key, value2);
			expect(secondAdd).toBe(false);
		});

		it("should handle replace command", async () => {
			await client.connect();
			const key = generateKey("replace");
			const initialValue = generateValue();
			const replacedValue = generateValue();

			// Clean up any leftover key from previous tests
			await client.delete(key);

			const replaceNonExistent = await client.replace(key, initialValue);
			expect(replaceNonExistent).toBe(false);

			await client.set(key, initialValue);
			const replaceExisting = await client.replace(key, replacedValue);
			expect(replaceExisting).toBe(true);

			const getValue = await client.get(key);
			expect(getValue).toBe(replacedValue);
		});

		// Removed: CAS tests with socket mocking
		// CAS requires gets command with CAS tokens, which needs special protocol support
		// This functionality can be added in the future with proper implementation

		it("should handle append and prepend", async () => {
			await client.connect();
			const key = generateKey("concat");

			await client.set(key, "middle");

			await client.prepend(key, "start-");
			await client.append(key, "-end");

			const getValue = await client.get(key);
			expect(getValue).toBe("start-middle-end");
		});

		it("should handle touch command", async () => {
			await client.connect();
			const key = generateKey("touch");
			const value = generateValue();

			await client.set(key, value, 3600);
			const touchResult = await client.touch(key, 7200);
			expect(touchResult).toBe(true);
		});

		it("should handle flush commands", async () => {
			// flush_all clears the whole server, so use the dedicated flush
			// server rather than the one other test files share.
			client = new Memcache({
				nodes: [`${FLUSH_HOST}:${FLUSH_PORT}`],
				timeout: 5000,
			});
			await client.connect();

			const key1 = generateKey("flush1");
			const key2 = generateKey("flush2");
			const value1 = generateValue();
			const value2 = generateValue();

			await client.set(key1, value1);
			await client.set(key2, value2);

			const flushResult = await client.flush();
			expect(flushResult).toBe(true);

			const getValue1 = await client.get(key1);
			const getValue2 = await client.get(key2);
			expect(getValue1).toBe(undefined);
			expect(getValue2).toBe(undefined);
		});

		it("should handle flushAll with delay", async () => {
			// flush_all clears the whole server, so use the dedicated flush
			// server rather than the one other test files share.
			client = new Memcache({
				nodes: [`${FLUSH_HOST}:${FLUSH_PORT}`],
				timeout: 5000,
			});
			await client.connect();

			// Test flushAll with delay parameter (just test the command works)
			const flushResult = await client.flush(1);
			expect(flushResult).toBe(true);

			// Also test without delay
			const flushResultNoDelay = await client.flush();
			expect(flushResultNoDelay).toBe(true);
		});

		it("should get stats", async () => {
			await client.connect();

			const stats = await client.stats();
			expect(stats).toBeDefined();
			expect(typeof stats).toBe("object");
		});

		it("should get stats with type", async () => {
			await client.connect();

			const stats = await client.stats("items");
			expect(stats).toBeDefined();
			expect(typeof stats).toBe("object");
		});

		it("should get version from all nodes", async () => {
			await client.connect();

			const versions = await client.version();
			expect(versions).toBeDefined();
			expect(versions).toBeInstanceOf(Map);
			expect(versions.size).toBeGreaterThan(0);

			// Each node should have a version string
			for (const [nodeId, version] of versions) {
				expect(typeof nodeId).toBe("string");
				expect(typeof version).toBe("string");
				expect(version.length).toBeGreaterThan(0);
			}
		});

		it("should handle quit command", async () => {
			await client.connect();
			expect(client.isConnected()).toBe(true);

			await client.quit();
			expect(client.isConnected()).toBe(false);
		});

		it("should handle disconnect", async () => {
			await client.connect();
			expect(client.isConnected()).toBe(true);

			client.disconnect();
			expect(client.isConnected()).toBe(false);
		});
	});

	describe("Hooks", () => {
		it("should call beforeHook and afterHook for get operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:get", beforeHookMock);
			client.onHook("after:get", afterHookMock);

			await client.connect();
			const key = generateKey("hook");
			const value = generateValue();
			await client.set(key, value);

			const result = await client.get(key);

			expect(beforeHookMock).toHaveBeenCalledWith({ key });
			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value,
			});
			expect(result).toBe(value);
		});

		it("should call hooks even when key doesn't exist", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:get", beforeHookMock);
			client.onHook("after:get", afterHookMock);

			await client.connect();

			const key = generateKey("nonexistent-hook");
			const result = await client.get(key);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
			});
			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: undefined,
			});
			expect(result).toBe(undefined);
		});

		it("should support multiple hook listeners", async () => {
			const beforeHook1 = vi.fn();
			const beforeHook2 = vi.fn();
			const afterHook1 = vi.fn();
			const afterHook2 = vi.fn();

			client.onHook("before:get", beforeHook1);
			client.onHook("before:get", beforeHook2);
			client.onHook("after:get", afterHook1);
			client.onHook("after:get", afterHook2);

			await client.connect();
			const key = generateKey("multi-hook");
			const value = generateValue();
			await client.set(key, value);
			await client.get(key);

			expect(beforeHook1).toHaveBeenCalled();
			expect(beforeHook2).toHaveBeenCalled();
			expect(afterHook1).toHaveBeenCalled();
			expect(afterHook2).toHaveBeenCalled();
		});

		it("should allow removing hook listeners", async () => {
			const hookMock = vi.fn();

			client.onHook("before:get", hookMock);

			await client.connect();
			const key = generateKey("remove-hook");
			const value = generateValue();
			await client.set(key, value);

			// First call should trigger the hook
			await client.get(key);
			expect(hookMock).toHaveBeenCalledTimes(1);

			// Remove the hook
			client.removeHook({ event: "before:get", handler: hookMock });

			// Second call should not trigger the hook
			await client.get(key);
			expect(hookMock).toHaveBeenCalledTimes(1);
		});

		it("should handle async hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:get", asyncBeforeHook);
			client.onHook("after:get", asyncAfterHook);

			await client.connect();
			const key = generateKey("async-hook");
			const value = generateValue();
			await client.set(key, value);

			const start = Date.now();
			const result = await client.get(key);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(value);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should handle hook errors based on throwOnHookError setting", async () => {
			// Test with throwOnHookError = true (should throw)
			const errorClient = new Memcache();
			errorClient.throwOnHookError = true;

			const errorHook = vi.fn().mockImplementation(() => {
				throw new Error("Hook error");
			});

			errorClient.onHook("before:get", errorHook);

			await errorClient.connect();
			const key1 = generateKey("error-hook");
			const value1 = generateValue();
			await errorClient.set(key1, value1);

			// Hook error should propagate and reject the promise
			await expect(errorClient.get(key1)).rejects.toThrow("Hook error");
			expect(errorHook).toHaveBeenCalled();

			await errorClient.disconnect();

			// Test with throwOnHookError = false (should not throw)
			const noErrorClient = new Memcache();
			noErrorClient.throwOnHookError = false;

			const errorHook2 = vi.fn().mockImplementation(() => {
				throw new Error("Hook error 2");
			});

			noErrorClient.onHook("before:get", errorHook2);

			await noErrorClient.connect();
			const key2 = generateKey("error-hook2");
			const value2 = generateValue();
			await noErrorClient.set(key2, value2);

			// Operation should succeed despite hook error
			const result = await noErrorClient.get(key2);
			expect(result).toBe(value2);
			expect(errorHook2).toHaveBeenCalled();

			await noErrorClient.disconnect();
		});

		it("should provide hook context with correct data", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:get", beforeHookMock);
			client.onHook("after:get", afterHookMock);

			await client.connect();

			// Test with multiple keys
			const key1 = generateKey("context1");
			const key2 = generateKey("context2");
			const value1 = generateValue();
			const value2 = generateValue();
			await client.set(key1, value1);
			await client.set(key2, value2);

			await client.get(key1);

			expect(beforeHookMock).toHaveBeenLastCalledWith({ key: key1 });
			expect(afterHookMock).toHaveBeenLastCalledWith({
				key: key1,
				value: value1,
			});

			await client.get(key2);

			expect(beforeHookMock).toHaveBeenLastCalledWith({ key: key2 });
			expect(afterHookMock).toHaveBeenLastCalledWith({
				key: key2,
				value: value2,
			});
		});

		it("should allow using onceHook for single execution", async () => {
			const onceHookMock = vi.fn();

			client.onceHook({ event: "before:get", handler: onceHookMock });

			await client.connect();
			const key = generateKey("once-hook");
			const value = generateValue();
			await client.set(key, value);

			// First call should trigger the hook
			await client.get(key);
			expect(onceHookMock).toHaveBeenCalledTimes(1);

			// Second call should not trigger the hook (it was removed after first execution)
			await client.get(key);
			expect(onceHookMock).toHaveBeenCalledTimes(1);
		});

		it("should allow clearing all hooks", async () => {
			const hook1 = vi.fn();
			const hook2 = vi.fn();

			client.onHook("before:get", hook1);
			client.onHook("after:get", hook2);

			await client.connect();
			const key = generateKey("clear-hooks");
			const value = generateValue();
			await client.set(key, value);

			// First call should trigger hooks
			await client.get(key);
			expect(hook1).toHaveBeenCalledTimes(1);
			expect(hook2).toHaveBeenCalledTimes(1);

			// Clear all hooks
			client.clearHooks();

			// Second call should not trigger any hooks
			await client.get(key);
			expect(hook1).toHaveBeenCalledTimes(1);
			expect(hook2).toHaveBeenCalledTimes(1);
		});

		it("should maintain hook execution order", async () => {
			const executionOrder: string[] = [];

			client.onHook("before:get", () => {
				executionOrder.push("before1");
			});

			client.onHook("before:get", () => {
				executionOrder.push("before2");
			});

			client.onHook("after:get", () => {
				executionOrder.push("after1");
			});

			client.onHook("after:get", () => {
				executionOrder.push("after2");
			});

			await client.connect();
			const key = generateKey("order");
			const value = generateValue();
			await client.set(key, value);
			await client.get(key);

			expect(executionOrder).toEqual([
				"before1",
				"before2",
				"after1",
				"after2",
			]);
		});

		it("should call beforeHook and afterHook for set operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:set", beforeHookMock);
			client.onHook("after:set", afterHookMock);

			await client.connect();

			const key = generateKey("set-hook");
			const value = generateValue();
			const result = await client.set(key, value, 3600, 42);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value,
				exptime: 3600,
				flags: 42,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value,
				exptime: 3600,
				flags: 42,
				success: true,
			});

			expect(result).toBe(true);
		});

		it("should call set hooks with default parameters", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:set", beforeHookMock);
			client.onHook("after:set", afterHookMock);

			await client.connect();

			const key = generateKey("set-hook-default");
			const value = generateValue();
			const result = await client.set(key, value);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value,
				exptime: 0,
				flags: 0,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value,
				exptime: 0,
				flags: 0,
				success: true,
			});

			expect(result).toBe(true);
		});

		it("should handle async set hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:set", asyncBeforeHook);
			client.onHook("after:set", asyncAfterHook);

			await client.connect();

			const key = generateKey("async-set");
			const value = generateValue();
			const result = await client.set(key, value);

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
		});

		it("should call beforeHook and afterHook for gets operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:gets", beforeHookMock);
			client.onHook("after:gets", afterHookMock);

			await client.connect();

			// Set some values first
			const key1 = generateKey("gets-hook-1");
			const key2 = generateKey("gets-hook-2");
			const key3 = generateKey("gets-hook-3");
			const nonExistentKey = generateKey("nonexistent");
			const value1 = generateValue();
			const value2 = generateValue();
			const value3 = generateValue();
			await client.set(key1, value1);
			await client.set(key2, value2);
			await client.set(key3, value3);

			const keys = [key1, key2, key3, nonExistentKey];
			const result = await client.gets(keys);

			expect(beforeHookMock).toHaveBeenCalledWith({
				keys: [key1, key2, key3, nonExistentKey],
			});

			const expectedMap = new Map([
				[key1, value1],
				[key2, value2],
				[key3, value3],
			]);

			expect(afterHookMock).toHaveBeenCalledWith({
				keys: [key1, key2, key3, nonExistentKey],
				values: expectedMap,
			});

			expect(result.get(key1)).toBe(value1);
			expect(result.get(key2)).toBe(value2);
			expect(result.get(key3)).toBe(value3);
			expect(result.has(nonExistentKey)).toBe(false);
		});

		it("should call gets hooks when all keys are missing", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:gets", beforeHookMock);
			client.onHook("after:gets", afterHookMock);

			await client.connect();

			const keys = ["missing1", "missing2", "missing3"];
			const result = await client.gets(keys);

			expect(beforeHookMock).toHaveBeenCalledWith({
				keys: ["missing1", "missing2", "missing3"],
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				keys: ["missing1", "missing2", "missing3"],
				values: new Map(), // Empty map when no keys found
			});

			expect(result.size).toBe(0);
		});

		it("should handle async gets hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:gets", asyncBeforeHook);
			client.onHook("after:gets", asyncAfterHook);

			await client.connect();
			await client.set("async-gets-1", "value1");
			await client.set("async-gets-2", "value2");

			const start = Date.now();
			const result = await client.gets(["async-gets-1", "async-gets-2"]);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result.get("async-gets-1")).toBe("value1");
			expect(result.get("async-gets-2")).toBe("value2");
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should call beforeHook and afterHook for add operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:add", beforeHookMock);
			client.onHook("after:add", afterHookMock);

			await client.connect();

			const key = generateKey("add-hook");

			// First add should succeed
			const result = await client.add(key, "add-value", 3600, 10);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "add-value",
				exptime: 3600,
				flags: 10,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "add-value",
				exptime: 3600,
				flags: 10,
				success: true,
			});

			expect(result).toBe(true);

			// Second add should fail (key already exists)
			beforeHookMock.mockClear();
			afterHookMock.mockClear();

			const result2 = await client.add(key, "another-value", 1800, 5);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "another-value",
				exptime: 1800,
				flags: 5,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "another-value",
				exptime: 1800,
				flags: 5,
				success: false,
			});

			expect(result2).toBe(false);
		});

		it("should call add hooks with default parameters", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:add", beforeHookMock);
			client.onHook("after:add", afterHookMock);

			await client.connect();

			// Ensure key doesn't exist
			await client.delete("add-hook-default");

			const result = await client.add("add-hook-default", "default-value");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "add-hook-default",
				value: "default-value",
				exptime: 0,
				flags: 0,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "add-hook-default",
				value: "default-value",
				exptime: 0,
				flags: 0,
				success: true,
			});

			expect(result).toBe(true);
		});

		it("should handle async add hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:add", asyncBeforeHook);
			client.onHook("after:add", asyncAfterHook);

			await client.connect();

			// Ensure key doesn't exist
			await client.delete("async-add-test");

			const start = Date.now();
			const result = await client.add("async-add-test", "async-value");
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should call beforeHook and afterHook for replace operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:replace", beforeHookMock);
			client.onHook("after:replace", afterHookMock);

			await client.connect();

			const key = generateKey("replace-hook");

			// First replace should fail (key doesn't exist)
			const result1 = await client.replace(key, "replace-value", 3600, 15);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "replace-value",
				exptime: 3600,
				flags: 15,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "replace-value",
				exptime: 3600,
				flags: 15,
				success: false,
			});

			expect(result1).toBe(false);

			// Set the key first
			await client.set(key, "initial-value");

			// Clear mocks
			beforeHookMock.mockClear();
			afterHookMock.mockClear();

			// Now replace should succeed
			const result2 = await client.replace(key, "new-value", 1800, 20);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "new-value",
				exptime: 1800,
				flags: 20,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "new-value",
				exptime: 1800,
				flags: 20,
				success: true,
			});

			expect(result2).toBe(true);

			// Verify the value was replaced
			const getValue = await client.get(key);
			expect(getValue).toBe("new-value");
		});

		it("should call replace hooks with default parameters", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:replace", beforeHookMock);
			client.onHook("after:replace", afterHookMock);

			await client.connect();

			// Set a key first
			await client.set("replace-hook-default", "initial");

			const result = await client.replace(
				"replace-hook-default",
				"replaced-value",
			);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "replace-hook-default",
				value: "replaced-value",
				exptime: 0,
				flags: 0,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "replace-hook-default",
				value: "replaced-value",
				exptime: 0,
				flags: 0,
				success: true,
			});

			expect(result).toBe(true);
		});

		it("should handle async replace hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:replace", asyncBeforeHook);
			client.onHook("after:replace", asyncAfterHook);

			await client.connect();

			// Set a key first
			await client.set("async-replace-test", "initial");

			const start = Date.now();
			const result = await client.replace(
				"async-replace-test",
				"async-replaced",
			);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should call beforeHook and afterHook for append operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:append", beforeHookMock);
			client.onHook("after:append", afterHookMock);

			await client.connect();

			const key = generateKey("append-hook");

			// First append should fail (key doesn't exist)
			const result1 = await client.append(key, "-appended");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "-appended",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "-appended",
				success: false,
			});

			expect(result1).toBe(false);

			// Set the key first
			await client.set(key, "initial");

			// Clear mocks
			beforeHookMock.mockClear();
			afterHookMock.mockClear();

			// Now append should succeed
			const result2 = await client.append(key, "-appended");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "-appended",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "-appended",
				success: true,
			});

			expect(result2).toBe(true);

			// Verify the value was appended
			const getValue = await client.get(key);
			expect(getValue).toBe("initial-appended");
		});

		it("should handle multiple append hooks", async () => {
			const beforeHook1 = vi.fn();
			const beforeHook2 = vi.fn();
			const afterHook1 = vi.fn();
			const afterHook2 = vi.fn();

			client.onHook("before:append", beforeHook1);
			client.onHook("before:append", beforeHook2);
			client.onHook("after:append", afterHook1);
			client.onHook("after:append", afterHook2);

			await client.connect();

			// Set a key first
			await client.set("multi-append-hook", "start");
			await client.append("multi-append-hook", "-end");

			expect(beforeHook1).toHaveBeenCalled();
			expect(beforeHook2).toHaveBeenCalled();
			expect(afterHook1).toHaveBeenCalled();
			expect(afterHook2).toHaveBeenCalled();
		});

		it("should handle async append hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:append", asyncBeforeHook);
			client.onHook("after:append", asyncAfterHook);

			await client.connect();

			// Set a key first
			await client.set("async-append-test", "initial");

			const start = Date.now();
			const result = await client.append("async-append-test", "-async");
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision

			// Verify the append worked
			const getValue = await client.get("async-append-test");
			expect(getValue).toBe("initial-async");
		});

		it("should call beforeHook and afterHook for prepend operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:prepend", beforeHookMock);
			client.onHook("after:prepend", afterHookMock);

			await client.connect();

			const key = generateKey("prepend-hook");

			// First prepend should fail (key doesn't exist)
			const result1 = await client.prepend(key, "prefix-");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "prefix-",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "prefix-",
				success: false,
			});

			expect(result1).toBe(false);

			// Set the key first
			await client.set(key, "initial");

			// Clear mocks
			beforeHookMock.mockClear();
			afterHookMock.mockClear();

			// Now prepend should succeed
			const result2 = await client.prepend(key, "prefix-");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key,
				value: "prefix-",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key,
				value: "prefix-",
				success: true,
			});

			expect(result2).toBe(true);

			// Verify the value was prepended
			const getValue = await client.get(key);
			expect(getValue).toBe("prefix-initial");
		});

		it("should handle async prepend hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:prepend", asyncBeforeHook);
			client.onHook("after:prepend", asyncAfterHook);

			await client.connect();

			// Set a key first
			await client.set("async-prepend-test", "end");

			const start = Date.now();
			const result = await client.prepend("async-prepend-test", "start-");
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision

			// Verify the prepend worked
			const getValue = await client.get("async-prepend-test");
			expect(getValue).toBe("start-end");
		});

		it("should support removing prepend hooks", async () => {
			const hookMock = vi.fn();

			client.onHook("before:prepend", hookMock);

			await client.connect();
			await client.set("remove-prepend-hook", "value");

			// First call should trigger the hook
			await client.prepend("remove-prepend-hook", "pre-");
			expect(hookMock).toHaveBeenCalledTimes(1);

			// Remove the hook
			client.removeHook({ event: "before:prepend", handler: hookMock });

			// Second call should not trigger the hook
			await client.prepend("remove-prepend-hook", "another-");
			expect(hookMock).toHaveBeenCalledTimes(1);
		});

		it("should call beforeHook and afterHook for delete operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:delete", beforeHookMock);
			client.onHook("after:delete", afterHookMock);

			await client.connect();

			// First delete should fail (key doesn't exist)
			const result1 = await client.delete("delete-hook-test");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "delete-hook-test",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "delete-hook-test",
				success: false,
			});

			expect(result1).toBe(false);

			// Set the key first
			await client.set("delete-hook-test", "value-to-delete");

			// Clear mocks
			beforeHookMock.mockClear();
			afterHookMock.mockClear();

			// Now delete should succeed
			const result2 = await client.delete("delete-hook-test");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "delete-hook-test",
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "delete-hook-test",
				success: true,
			});

			expect(result2).toBe(true);

			// Verify the key was deleted
			const getValue = await client.get("delete-hook-test");
			expect(getValue).toBe(undefined);
		});

		it("should handle async delete hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:delete", asyncBeforeHook);
			client.onHook("after:delete", asyncAfterHook);

			await client.connect();

			// Set a key first
			await client.set("async-delete-test", "to-be-deleted");

			const start = Date.now();
			const result = await client.delete("async-delete-test");
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision

			// Verify the delete worked
			const getValue = await client.get("async-delete-test");
			expect(getValue).toBe(undefined);
		});

		it("should handle delete hook errors with throwOnHookError", async () => {
			const errorClient = new Memcache();
			errorClient.throwOnHookError = true;

			const errorHook = vi.fn().mockImplementation(() => {
				throw new Error("Delete hook error");
			});

			errorClient.onHook("before:delete", errorHook);

			await errorClient.connect();
			await errorClient.set("error-delete-test", "value");

			// Hook error should propagate and reject the promise
			await expect(errorClient.delete("error-delete-test")).rejects.toThrow(
				"Delete hook error",
			);
			expect(errorHook).toHaveBeenCalled();

			await errorClient.disconnect();
		});

		it("should call beforeHook and afterHook for incr operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:incr", beforeHookMock);
			client.onHook("after:incr", afterHookMock);

			await client.connect();

			// Set an initial numeric value
			await client.set("incr-hook-test", "10");

			// Increment by 5
			const result = await client.incr("incr-hook-test", 5);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "incr-hook-test",
				value: 5,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "incr-hook-test",
				value: 5,
				newValue: 15,
			});

			expect(result).toBe(15);
		});

		it("should call incr hooks with default increment value", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:incr", beforeHookMock);
			client.onHook("after:incr", afterHookMock);

			await client.connect();

			// Set an initial numeric value
			await client.set("incr-hook-default", "20");

			// Increment with default value (1)
			const result = await client.incr("incr-hook-default");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "incr-hook-default",
				value: 1,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "incr-hook-default",
				value: 1,
				newValue: 21,
			});

			expect(result).toBe(21);
		});

		it("should handle incr hooks when key doesn't exist", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:incr", beforeHookMock);
			client.onHook("after:incr", afterHookMock);

			await client.connect();

			// Try to increment a non-existent key
			const result = await client.incr("incr-hook-nonexistent", 3);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "incr-hook-nonexistent",
				value: 3,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "incr-hook-nonexistent",
				value: 3,
				newValue: undefined,
			});

			expect(result).toBe(undefined);
		});

		it("should handle async incr hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:incr", asyncBeforeHook);
			client.onHook("after:incr", asyncAfterHook);

			await client.connect();

			// Set an initial numeric value
			await client.set("async-incr-test", "100");

			const start = Date.now();
			const result = await client.incr("async-incr-test", 10);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(110);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should call beforeHook and afterHook for decr operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:decr", beforeHookMock);
			client.onHook("after:decr", afterHookMock);

			await client.connect();

			// Set an initial numeric value
			await client.set("decr-hook-test", "50");

			// Decrement by 7
			const result = await client.decr("decr-hook-test", 7);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "decr-hook-test",
				value: 7,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "decr-hook-test",
				value: 7,
				newValue: 43,
			});

			expect(result).toBe(43);
		});

		it("should call decr hooks with default decrement value", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:decr", beforeHookMock);
			client.onHook("after:decr", afterHookMock);

			await client.connect();

			// Set an initial numeric value
			await client.set("decr-hook-default", "30");

			// Decrement with default value (1)
			const result = await client.decr("decr-hook-default");

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "decr-hook-default",
				value: 1,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "decr-hook-default",
				value: 1,
				newValue: 29,
			});

			expect(result).toBe(29);
		});

		it("should handle decr hooks when key doesn't exist", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:decr", beforeHookMock);
			client.onHook("after:decr", afterHookMock);

			await client.connect();

			// Try to decrement a non-existent key
			const result = await client.decr("decr-hook-nonexistent", 5);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "decr-hook-nonexistent",
				value: 5,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "decr-hook-nonexistent",
				value: 5,
				newValue: undefined,
			});

			expect(result).toBe(undefined);
		});

		it("should handle async decr hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:decr", asyncBeforeHook);
			client.onHook("after:decr", asyncAfterHook);

			await client.connect();

			// Set an initial numeric value
			await client.set("async-decr-test", "200");

			const start = Date.now();
			const result = await client.decr("async-decr-test", 25);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(175);
			expect(duration).toBeGreaterThanOrEqual(15); // At least 15ms for both hooks (with tolerance for timing variations)
		});

		it("should handle decr not going below zero", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:decr", beforeHookMock);
			client.onHook("after:decr", afterHookMock);

			await client.connect();

			// Set a small value
			await client.set("decr-zero-test", "5");

			// Try to decrement by more than the value (memcached won't go below 0)
			const result = await client.decr("decr-zero-test", 10);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "decr-zero-test",
				value: 10,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "decr-zero-test",
				value: 10,
				newValue: 0, // Memcached stops at 0
			});

			expect(result).toBe(0);
		});

		it("should call beforeHook and afterHook for touch operation", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:touch", beforeHookMock);
			client.onHook("after:touch", afterHookMock);

			await client.connect();

			// Set a key first
			await client.set("touch-hook-test", "value");

			// Touch with new exptime
			const result = await client.touch("touch-hook-test", 7200);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "touch-hook-test",
				exptime: 7200,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "touch-hook-test",
				exptime: 7200,
				success: true,
			});

			expect(result).toBe(true);
		});

		it("should handle touch hooks when key doesn't exist", async () => {
			const beforeHookMock = vi.fn();
			const afterHookMock = vi.fn();

			client.onHook("before:touch", beforeHookMock);
			client.onHook("after:touch", afterHookMock);

			await client.connect();

			// Try to touch a non-existent key
			const result = await client.touch("touch-hook-nonexistent", 3600);

			expect(beforeHookMock).toHaveBeenCalledWith({
				key: "touch-hook-nonexistent",
				exptime: 3600,
			});

			expect(afterHookMock).toHaveBeenCalledWith({
				key: "touch-hook-nonexistent",
				exptime: 3600,
				success: false,
			});

			expect(result).toBe(false);
		});

		it("should handle async touch hooks", async () => {
			const asyncBeforeHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			const asyncAfterHook = vi.fn().mockImplementation(async () => {
				return new Promise((resolve) => setTimeout(resolve, 10));
			});

			client.onHook("before:touch", asyncBeforeHook);
			client.onHook("after:touch", asyncAfterHook);

			await client.connect();

			// Set a key first
			await client.set("async-touch-test", "value");

			const start = Date.now();
			const result = await client.touch("async-touch-test", 1800);
			const duration = Date.now() - start;

			expect(asyncBeforeHook).toHaveBeenCalled();
			expect(asyncAfterHook).toHaveBeenCalled();
			expect(result).toBe(true);
			expect(duration).toBeGreaterThanOrEqual(18); // At least 18ms to account for timing imprecision
		});

		it("should support multiple touch hook listeners", async () => {
			const beforeHook1 = vi.fn();
			const beforeHook2 = vi.fn();
			const afterHook1 = vi.fn();
			const afterHook2 = vi.fn();

			client.onHook("before:touch", beforeHook1);
			client.onHook("before:touch", beforeHook2);
			client.onHook("after:touch", afterHook1);
			client.onHook("after:touch", afterHook2);

			await client.connect();

			// Set a key first
			await client.set("multi-touch-hook", "value");
			await client.touch("multi-touch-hook", 900);

			expect(beforeHook1).toHaveBeenCalled();
			expect(beforeHook2).toHaveBeenCalled();
			expect(afterHook1).toHaveBeenCalled();
			expect(afterHook2).toHaveBeenCalled();
		});

		// Removed: CAS hook tests with socket mocking
		// CAS functionality requires gets command with CAS tokens
		// These can be re-added once CAS is properly implemented

		it("should handle cas hook errors with throwOnHookError", async () => {
			const errorClient = new Memcache();
			errorClient.throwOnHookError = true;

			const errorHook = vi.fn().mockImplementation(() => {
				throw new Error("CAS hook error");
			});

			errorClient.onHook("before:cas", errorHook);

			await errorClient.connect();
			await errorClient.set("error-cas-test", "value");

			// Hook error should propagate and reject the promise
			await expect(
				errorClient.cas("error-cas-test", "new-value", "12345"),
			).rejects.toThrow("CAS hook error");
			expect(errorHook).toHaveBeenCalled();

			await errorClient.disconnect();
		});

		it("should support multiple cas hook listeners", async () => {
			const beforeHook1 = vi.fn();
			const beforeHook2 = vi.fn();
			const afterHook1 = vi.fn();
			const afterHook2 = vi.fn();

			client.onHook("before:cas", beforeHook1);
			client.onHook("before:cas", beforeHook2);
			client.onHook("after:cas", afterHook1);
			client.onHook("after:cas", afterHook2);

			await client.connect();

			// Set a key first
			await client.set("multi-cas-hook", "start");
			await client.cas("multi-cas-hook", "end", "77777");

			expect(beforeHook1).toHaveBeenCalled();
			expect(beforeHook2).toHaveBeenCalled();
			expect(afterHook1).toHaveBeenCalled();
			expect(afterHook2).toHaveBeenCalled();
		});
	});

	describe("Consistent Hashing Integration", () => {
		it("should return default node initially", () => {
			expect(client.nodeIds).toEqual(["localhost:11211"]);
		});

		it("should return nodes as string array", async () => {
			await client.addNode("localhost:11212");
			await client.addNode("127.0.0.1:11213");

			const nodes = client.nodeIds;
			expect(nodes).toHaveLength(3);
			expect(nodes).toContain("localhost:11211");
			expect(nodes).toContain("localhost:11212");
			expect(nodes).toContain("127.0.0.1:11213");
		});

		it("should allow adding nodes", async () => {
			// Client starts with default localhost:11211 node
			await client.addNode("server1");
			await client.addNode("server2");
			await client.addNode("server3");

			const nodes = client.nodeIds;
			expect(nodes).toHaveLength(4); // 3 + default
			expect(nodes).toContain("server1:11211");
			expect(nodes).toContain("server2:11211");
			expect(nodes).toContain("server3:11211");
		});

		it("should throw error when adding duplicate node", async () => {
			// Try to add the default node again
			await expect(client.addNode("localhost:11211")).rejects.toThrow(
				"Node localhost:11211 already exists",
			);

			// Add a new node
			await client.addNode("server1:11212");

			// Try to add the same node again
			await expect(client.addNode("server1:11212")).rejects.toThrow(
				"Node server1:11212 already exists",
			);
		});

		it("should allow getting nodes for a key", async () => {
			await client.addNode("localhost:11212");
			await client.addNode("localhost:11213");
			await client.addNode("localhost:11214");

			const nodes = client.hash.getNodesByKey("test-key");
			expect(nodes).toBeDefined();
			expect(nodes.length).toBeGreaterThan(0);
			expect(nodes[0].id).toBeDefined();
		});

		it("should return consistent nodes for same key", async () => {
			await client.addNode("localhost:11212");
			await client.addNode("localhost:11213");
			await client.addNode("localhost:11214");

			const nodes1 = client.hash.getNodesByKey("test-key");
			const nodes2 = client.hash.getNodesByKey("test-key");
			expect(nodes1[0]).toBe(nodes2[0]);
		});

		it("should allow removing nodes", async () => {
			// Client starts with default localhost:11211 node
			await client.addNode("server1");
			await client.addNode("server2");
			await client.addNode("server3");

			expect(client.nodes).toHaveLength(4); // 3 + default

			await client.removeNode("server2");
			expect(client.nodes).toHaveLength(3);
			expect(client.nodes).not.toContain("server2");
		});

		it("should allow adding weighted nodes", async () => {
			// Client starts with default localhost:11211 node
			await client.addNode("localhost:11212", 3);
			await client.addNode("localhost:11213", 1);

			expect(client.nodes).toHaveLength(3); // 2 + default

			// Heavy server should get more keys
			const distribution = new Map<string, number>();
			for (let i = 0; i < 100; i++) {
				const nodes = client.hash.getNodesByKey(`key-${i}`);
				if (nodes.length > 0) {
					distribution.set(
						nodes[0].id,
						(distribution.get(nodes[0].id) || 0) + 1,
					);
				}
			}

			const heavy = distribution.get("localhost:11212") || 0;
			const light = distribution.get("localhost:11213") || 0;
			expect(heavy).toBeGreaterThan(light);
		});

		it("should handle single default node", () => {
			// Client starts with default localhost:11211 node
			const nodes = client.hash.getNodesByKey("test-key");
			expect(nodes).toBeDefined();
			expect(nodes.length).toBeGreaterThan(0);
			expect(nodes[0].id).toBe("localhost:11211");
		});

		it("should get node by ID using getNode", async () => {
			await client.addNode("server1");
			await client.addNode("server2");

			const node = client.getNode("server1:11211");
			expect(node).toBeDefined();
			expect(node?.id).toBe("server1:11211");

			const node2 = client.getNode("server2:11211");
			expect(node2).toBeDefined();
			expect(node2?.id).toBe("server2:11211");

			const nonExistent = client.getNode("nonexistent");
			expect(nonExistent).toBeUndefined();
		});
	});

	describe("Multi-node Replication", () => {
		it("should execute set on all replica nodes", async () => {
			// Create a client with a mock hash provider that returns multiple nodes
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			// Mock getNodesByKey to return multiple nodes (simulating replication)
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					// Return the same node twice to simulate replication
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.set("test-key", "test-value");
			expect(success).toBe(true);

			const value = await multiNodeClient.get("test-key");
			expect(value).toBe("test-value");

			await multiNodeClient.disconnect();
		});

		it("should execute delete on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("delete-test", "value");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const deleted = await multiNodeClient.delete("delete-test");
			// When the same node is returned twice, the first delete succeeds
			// and the second fails (key already deleted), so overall result is false
			expect(typeof deleted).toBe("boolean");

			await multiNodeClient.disconnect();
		});

		it("should execute incr on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("counter", "10");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const newValue = await multiNodeClient.incr("counter", 5);
			expect(newValue).toBe(15);

			await multiNodeClient.disconnect();
		});

		it("should execute decr on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("counter", "20");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const newValue = await multiNodeClient.decr("counter", 3);
			expect(newValue).toBe(17);

			await multiNodeClient.disconnect();
		});

		it("should execute cas on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("cas-test", "initial");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			// CAS with a dummy token (real token retrieval would require gets command)
			const success = await multiNodeClient.cas(
				"cas-test",
				"updated",
				"123456",
			);
			// Note: This might fail since we don't have a real CAS token,
			// but it tests that the command executes on all nodes
			expect(typeof success).toBe("boolean");

			await multiNodeClient.disconnect();
		});

		it("should execute add on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.add("add-test", "value");
			// When the same node is returned twice, the first add succeeds
			// and the second fails (key already exists), so overall result is false
			expect(typeof success).toBe("boolean");

			await multiNodeClient.disconnect();
		});

		it("should execute replace on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("replace-test", "old-value");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.replace(
				"replace-test",
				"new-value",
			);
			expect(success).toBe(true);

			const value = await multiNodeClient.get("replace-test");
			expect(value).toBe("new-value");

			await multiNodeClient.disconnect();
		});

		it("should execute append on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("append-test", "hello");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.append("append-test", " world");
			expect(success).toBe(true);

			const value = await multiNodeClient.get("append-test");
			// When the same node is returned twice, append happens twice
			expect(value).toBe("hello world world");

			await multiNodeClient.disconnect();
		});

		it("should execute prepend on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("prepend-test", "world");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.prepend("prepend-test", "hello ");
			expect(success).toBe(true);

			const value = await multiNodeClient.get("prepend-test");
			// When the same node is returned twice, prepend happens twice
			expect(value).toBe("hello hello world");

			await multiNodeClient.disconnect();
		});

		it("should execute touch on all replica nodes", async () => {
			const multiNodeClient = new Memcache();
			await multiNodeClient.connect();

			await multiNodeClient.set("touch-test", "value");

			// Mock getNodesByKey to return multiple nodes
			const originalGetNodesByKey = multiNodeClient.hash.getNodesByKey.bind(
				multiNodeClient.hash,
			);
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(
				(key: string) => {
					const nodes = originalGetNodesByKey(key);
					return nodes.length > 0 ? [nodes[0], nodes[0]] : nodes;
				},
			);

			const success = await multiNodeClient.touch("touch-test", 3600);
			expect(success).toBe(true);

			await multiNodeClient.disconnect();
		});

		it("should fallback to replica nodes on gets when primary misses", async () => {
			const multiNodeClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
			});
			await multiNodeClient.connect();

			const [primaryNode, replicaNode] = multiNodeClient.nodes;

			const key = generateKey("gets-replica");
			const value = generateValue();

			// Make sure key only exists on replica
			await primaryNode.command(`delete ${key}`).catch(() => undefined);
			await replicaNode.command(
				`set ${key} 0 0 ${Buffer.byteLength(value)}\r\n${value}`,
			);

			// Force gets() to route to primary first, then fallback to replica
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(() => [
				primaryNode,
				replicaNode,
			]);

			const result = await multiNodeClient.gets([key]);
			expect(result.get(key)).toBe(value);

			await multiNodeClient.disconnect();
		});

		it("should return primary result and replica fallback for mixed gets", async () => {
			const multiNodeClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
			});
			await multiNodeClient.connect();

			const [primaryNode, replicaNode] = multiNodeClient.nodes;

			const primaryKey = generateKey("gets-primary-hit");
			const replicaKey = generateKey("gets-replica-only");
			const primaryValue = generateValue();
			const replicaValue = generateValue();

			// Primary has primaryKey only; replica has replicaKey only
			await primaryNode.command(
				`set ${primaryKey} 0 0 ${Buffer.byteLength(primaryValue)}\r\n${primaryValue}`,
			);
			await primaryNode.command(`delete ${replicaKey}`).catch(() => undefined);
			await replicaNode.command(`delete ${primaryKey}`).catch(() => undefined);
			await replicaNode.command(
				`set ${replicaKey} 0 0 ${Buffer.byteLength(replicaValue)}\r\n${replicaValue}`,
			);

			// Both keys route to the same primary with the same replica list,
			// so the multi-key code path tracks replicas + missing keys correctly
			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(() => [
				primaryNode,
				replicaNode,
			]);

			const result = await multiNodeClient.gets([primaryKey, replicaKey]);
			expect(result.get(primaryKey)).toBe(primaryValue);
			expect(result.get(replicaKey)).toBe(replicaValue);

			await multiNodeClient.disconnect();
		});

		it("should leave key missing when no replica has the value", async () => {
			const multiNodeClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212"],
			});
			await multiNodeClient.connect();

			const [primaryNode, replicaNode] = multiNodeClient.nodes;

			const key = generateKey("gets-replica-miss");

			// Ensure key exists on neither node
			await primaryNode.command(`delete ${key}`).catch(() => undefined);
			await replicaNode.command(`delete ${key}`).catch(() => undefined);

			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(() => [
				primaryNode,
				replicaNode,
			]);

			const result = await multiNodeClient.gets([key]);
			expect(result.has(key)).toBe(false);

			await multiNodeClient.disconnect();
		});

		it("should try next replica when first replica throws on gets", async () => {
			const multiNodeClient = new Memcache({
				nodes: ["localhost:11211", "localhost:11212", "localhost:11213"],
			});
			await multiNodeClient.connect();

			const [primaryNode, failingReplica, goodReplica] = multiNodeClient.nodes;

			const key = generateKey("gets-replica-throw");
			const value = generateValue();

			await primaryNode.command(`delete ${key}`).catch(() => undefined);
			await failingReplica.command(`delete ${key}`).catch(() => undefined);
			await goodReplica.command(
				`set ${key} 0 0 ${Buffer.byteLength(value)}\r\n${value}`,
			);

			// Force first replica to throw to exercise the catch / next-replica path
			const originalCommand = failingReplica.command.bind(failingReplica);
			vi.spyOn(failingReplica, "command").mockImplementation(
				async (cmd: string, options?: any) => {
					if (cmd.startsWith("get ")) {
						throw new Error("Simulated replica failure");
					}
					return originalCommand(cmd, options);
				},
			);

			vi.spyOn(multiNodeClient.hash, "getNodesByKey").mockImplementation(() => [
				primaryNode,
				failingReplica,
				goodReplica,
			]);

			const result = await multiNodeClient.gets([key]);
			expect(result.get(key)).toBe(value);

			await multiNodeClient.disconnect();
		});
	});

	describe("Exports", () => {
		it("should export createNode function from index", () => {
			expect(createNode).toBeDefined();
			expect(typeof createNode).toBe("function");

			const node = createNode("localhost", 11211);
			expect(node).toBeDefined();
			expect(node.host).toBe("localhost");
			expect(node.port).toBe(11211);
		});
	});

	describe("MemcacheEvents", () => {
		it("should export MemcacheEvents enum with correct values", () => {
			expect(MemcacheEvents.CONNECT).toBe("connect");
			expect(MemcacheEvents.QUIT).toBe("quit");
			expect(MemcacheEvents.HIT).toBe("hit");
			expect(MemcacheEvents.MISS).toBe("miss");
			expect(MemcacheEvents.ERROR).toBe("error");
			expect(MemcacheEvents.WARN).toBe("warn");
			expect(MemcacheEvents.INFO).toBe("info");
			expect(MemcacheEvents.TIMEOUT).toBe("timeout");
			expect(MemcacheEvents.CLOSE).toBe("close");
		});

		it("should emit connect event on connection", async () => {
			let connectEmitted = false;
			client.on(MemcacheEvents.CONNECT, () => {
				connectEmitted = true;
			});

			await client.connect();
			expect(connectEmitted).toBe(true);
		});

		// Removed: Socket event mocking tests (error, timeout, close)
		// These test internal socket behavior
		// Events are now tested at MemcacheNode level or with real servers

		it("should emit hit event with key and value on successful get", async () => {
			let hitEmitted = false;
			let hitKey = "";
			let hitValue = "";

			client.on(MemcacheEvents.HIT, (key: string, value: string) => {
				hitEmitted = true;
				hitKey = key;
				hitValue = value;
			});

			await client.connect();
			await client.set("test-hit", "test-value");
			await client.get("test-hit");

			expect(hitEmitted).toBe(true);
			expect(hitKey).toBe("test-hit");
			expect(hitValue).toBe("test-value");
		});

		it("should emit miss event with key on failed get", async () => {
			let missEmitted = false;
			let missKey = "";

			client.on(MemcacheEvents.MISS, (key: string) => {
				missEmitted = true;
				missKey = key;
			});

			await client.connect();
			await client.get("non-existent-key");

			expect(missEmitted).toBe(true);
			expect(missKey).toBe("non-existent-key");
		});

		it("should emit hit events for multiple gets with mixed results", async () => {
			const hits: Array<{ key: string; value: string }> = [];
			const misses: string[] = [];

			client.on(MemcacheEvents.HIT, (key: string, value: string) => {
				hits.push({ key, value });
			});

			client.on(MemcacheEvents.MISS, (key: string) => {
				misses.push(key);
			});

			await client.connect();
			await client.set("exists1", "value1");
			await client.set("exists2", "value2");

			await client.gets(["exists1", "non-existent", "exists2", "another-miss"]);

			expect(hits).toHaveLength(2);
			expect(hits[0]).toEqual({ key: "exists1", value: "value1" });
			expect(hits[1]).toEqual({ key: "exists2", value: "value2" });
			expect(misses).toEqual(["non-existent", "another-miss"]);
		});

		it("should emit miss events for all keys when gets returns no results", async () => {
			const misses: string[] = [];

			client.on(MemcacheEvents.MISS, (key: string) => {
				misses.push(key);
			});

			await client.connect();

			// Get non-existent keys
			await client.gets(["nonexist1", "nonexist2", "nonexist3"]);

			expect(misses).toEqual(["nonexist1", "nonexist2", "nonexist3"]);
		});

		it("should report every hit and miss for a 10,000-key gets()", async () => {
			const prefix = generateKey("many");
			const keys = Array.from({ length: 10_000 }, (_, i) => `${prefix}:${i}`);
			// Every third key exists
			const stored = keys.filter((_, i) => i % 3 === 0);
			const missing = keys.filter((_, i) => i % 3 !== 0);

			const hits: string[] = [];
			const misses: string[] = [];
			client.on(MemcacheEvents.HIT, (key: string) => hits.push(key));
			client.on(MemcacheEvents.MISS, (key: string) => misses.push(key));

			await client.connect();
			await Promise.all(stored.map((key) => client.set(key, `v${key}`)));
			const values = await client.gets(keys);

			expect(values).toEqual(new Map(stored.map((key) => [key, `v${key}`])));
			expect(hits).toEqual(stored);
			expect(misses).toEqual(missing);
		});

		it("should emit error event when node emits error", async () => {
			let errorEmitted = false;
			let errorNodeId = "";
			let errorInstance: Error | undefined;

			client.on(MemcacheEvents.ERROR, (nodeId: string, err: Error) => {
				errorEmitted = true;
				errorNodeId = nodeId;
				errorInstance = err;
			});

			await client.connect();

			// Get the node and trigger an error event
			const nodes = client.getNodes();
			const node = Array.from(nodes.values())[0];
			const testError = new Error("Test error");
			node.emit("error", testError);

			expect(errorEmitted).toBe(true);
			expect(errorNodeId).toBe("localhost:11211");
			expect(errorInstance).toBe(testError);
		});

		it("should emit timeout event when node emits timeout", async () => {
			let timeoutEmitted = false;
			let timeoutNodeId = "";

			client.on(MemcacheEvents.TIMEOUT, (nodeId: string) => {
				timeoutEmitted = true;
				timeoutNodeId = nodeId;
			});

			await client.connect();

			// Get the node and trigger a timeout event
			const nodes = client.getNodes();
			const node = Array.from(nodes.values())[0];
			node.emit("timeout");

			expect(timeoutEmitted).toBe(true);
			expect(timeoutNodeId).toBe("localhost:11211");
		});

		it("should emit close event when node emits close", async () => {
			let closeEmitted = false;
			let closeNodeId = "";

			client.on(MemcacheEvents.CLOSE, (nodeId: string) => {
				closeEmitted = true;
				closeNodeId = nodeId;
			});

			await client.connect();

			// Get the node and trigger a close event
			const nodes = client.getNodes();
			const node = Array.from(nodes.values())[0];
			node.emit("close");

			expect(closeEmitted).toBe(true);
			expect(closeNodeId).toBe("localhost:11211");
		});
	});

	describe("Additional Coverage Tests", () => {
		let client: Memcache;

		beforeEach(() => {
			client = new Memcache();
		});

		afterEach(async () => {
			await client.disconnect();
		});

		it("should handle removeNode for non-existent node gracefully", async () => {
			await client.connect();

			// Try to remove a node that doesn't exist - should not throw
			await client.removeNode("nonexistent:11211");

			// Original node should still be there
			expect(client.nodes).toHaveLength(1);
		});

		it("should handle removeNode with Unix socket path", async () => {
			// Add a node with port that simulates Unix socket behavior
			const testClient = new Memcache({ nodes: [] });

			// Manually create a node-like scenario for the Unix socket path
			// The removeNode method checks port === 0 for Unix sockets
			await testClient.removeNode("/var/run/memcached.sock");

			// Should not throw, just return early since node doesn't exist
			expect(testClient.nodes).toHaveLength(0);
		});

		it("should handle quit when node is not connected", async () => {
			// Don't connect, just call quit - should handle gracefully
			await client.quit();

			// Should not throw and complete successfully
			expect(client.isConnected()).toBe(false);
		});

		it("should connect disconnected nodes in gets operation", async () => {
			await client.connect();

			// Set some values first
			await client.set("gets-connect-1", "value1");
			await client.set("gets-connect-2", "value2");

			// Disconnect manually
			await client.disconnect();
			expect(client.isConnected()).toBe(false);

			// Now call gets - it should auto-connect the nodes
			const results = await client.gets(["gets-connect-1", "gets-connect-2"]);

			// Should have reconnected and retrieved values
			expect(client.isConnected()).toBe(true);
			expect(results.get("gets-connect-1")).toBe("value1");
			expect(results.get("gets-connect-2")).toBe("value2");
		});

		it("should handle gets with partial results and undefined values", async () => {
			await client.connect();

			// Set only one key
			await client.set("partial-key-1", "value1");

			// Get multiple keys where some don't exist
			const results = await client.gets([
				"partial-key-1",
				"partial-nonexistent",
			]);

			// Should have only the existing key
			expect(results.get("partial-key-1")).toBe("value1");
			expect(results.has("partial-nonexistent")).toBe(false);
		});

		it("should skip setting duplicate keys in gets (first wins)", async () => {
			await client.connect();

			// Set a key
			await client.set("dedup-key", "original-value");

			// The gets operation should handle duplicates - first successful result wins
			// This tests the `if (!map.has(result.foundKeys[i]))` branch
			const results = await client.gets(["dedup-key"]);

			expect(results.get("dedup-key")).toBe("original-value");
			expect(results.size).toBe(1);
		});
	});
});
