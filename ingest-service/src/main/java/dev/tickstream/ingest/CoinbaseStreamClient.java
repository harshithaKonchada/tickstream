package dev.tickstream.ingest;

import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * Keeps one WebSocket connection open to Coinbase's public market-data feed and hands every
 * message to the parser and publisher.
 *
 * Long-lived connections fail in practice, so this class:
 *  - reconnects with exponential backoff (1s, 2s, 4s ... up to max-backoff) when the socket closes or errors;
 *  - runs a watchdog that forces a reconnect if no message has arrived for stale-after
 *    (a "half-open" connection can look alive while delivering nothing).
 *
 * It uses the JDK's built-in java.net.http WebSocket client, so no extra library is needed.
 * SmartLifecycle makes Spring start it after the Kafka producer is ready and stop it on shutdown.
 */
@Component
public class CoinbaseStreamClient implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(CoinbaseStreamClient.class);

	private final IngestProperties.Coinbase config;
	private final CoinbaseMessageParser parser;
	private final TickPublisher publisher;
	private final JsonMapper jsonMapper;
	private final MeterRegistry meterRegistry;

	private final HttpClient httpClient = HttpClient.newBuilder()
			.connectTimeout(Duration.ofSeconds(10))
			.executor(Executors.newCachedThreadPool(appClassLoaderThreads()))
			.build();
	private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
			Thread.ofPlatform().name("coinbase-ws").daemon(true).factory());
	private final AtomicReference<WebSocket> socket = new AtomicReference<>();
	private final AtomicReference<Instant> lastMessageAt = new AtomicReference<>(Instant.now());
	private final AtomicInteger connected = new AtomicInteger(0);
	private final Counter reconnects;

	private volatile boolean running;
	private volatile int failedAttempts;

	public CoinbaseStreamClient(IngestProperties properties, CoinbaseMessageParser parser, TickPublisher publisher,
			JsonMapper jsonMapper, MeterRegistry meterRegistry) {
		this.config = properties.coinbase();
		this.parser = parser;
		this.publisher = publisher;
		this.jsonMapper = jsonMapper;
		this.meterRegistry = meterRegistry;
		Gauge.builder("tickstream.coinbase.connected", connected, AtomicInteger::get)
				.description("1 while the Coinbase WebSocket is connected, otherwise 0")
				.register(meterRegistry);
		this.reconnects = Counter.builder("tickstream.coinbase.reconnects").register(meterRegistry);
	}

	/**
	 * Threads for the HttpClient's callbacks. By default the JDK runs them on threads whose context class loader
	 * is the system class loader, which cannot see classes inside the Spring Boot jar. The Kafka client loads
	 * classes through the context class loader, so publishing from such a thread fails with NoClassDefFoundError
	 * (only in the packaged jar, never in tests). These threads use this application's class loader instead.
	 */
	private static ThreadFactory appClassLoaderThreads() {
		ClassLoader appClassLoader = CoinbaseStreamClient.class.getClassLoader();
		ThreadFactory delegate = Thread.ofPlatform().name("coinbase-http-", 0).daemon(true).factory();
		return runnable -> {
			Thread thread = delegate.newThread(runnable);
			thread.setContextClassLoader(appClassLoader);
			return thread;
		};
	}

	@Override
	public void start() {
		if (!config.enabled()) {
			log.info("Coinbase stream disabled (tickstream.coinbase.enabled=false)");
			return;
		}
		running = true;
		scheduler.execute(this::connect);
		long checkEvery = Math.max(1, config.staleAfter().toSeconds() / 4);
		scheduler.scheduleWithFixedDelay(this::checkForStaleConnection, checkEvery, checkEvery, TimeUnit.SECONDS);
	}

	@Override
	public void stop() {
		running = false;
		WebSocket ws = socket.getAndSet(null);
		if (ws != null) {
			ws.sendClose(WebSocket.NORMAL_CLOSURE, "shutdown");
		}
		scheduler.shutdownNow();
	}

	@Override
	public boolean isRunning() {
		return running;
	}

	private void connect() {
		if (!running) {
			return;
		}
		log.info("Connecting to {} for {}", config.url(), config.productIds());
		httpClient.newWebSocketBuilder()
				.buildAsync(config.url(), new Listener())
				.whenComplete((ws, error) -> {
					if (error != null) {
						log.warn("Connection to Coinbase failed: {}", error.toString());
						scheduleReconnect();
						return;
					}
					socket.set(ws);
					connected.set(1);
					failedAttempts = 0;
					lastMessageAt.set(Instant.now());
					ws.sendText(subscribeMessage(), true);
					log.info("Connected and subscribed to the ticker channel");
				});
	}

	private String subscribeMessage() {
		return jsonMapper.writeValueAsString(Map.of(
				"type", "subscribe",
				"product_ids", config.productIds(),
				"channels", List.of("ticker", "heartbeat")));
	}

	private void scheduleReconnect() {
		connected.set(0);
		socket.set(null);
		if (!running) {
			return;
		}
		reconnects.increment();
		long delayMs = Math.min(config.maxBackoff().toMillis(), 1000L << Math.min(failedAttempts, 10));
		failedAttempts++;
		log.info("Reconnecting in {} ms (attempt {})", delayMs, failedAttempts);
		scheduler.schedule(this::connect, delayMs, TimeUnit.MILLISECONDS);
	}

	private void checkForStaleConnection() {
		WebSocket ws = socket.get();
		if (ws != null && Duration.between(lastMessageAt.get(), Instant.now()).compareTo(config.staleAfter()) > 0) {
			log.warn("No message for more than {}; dropping the connection", config.staleAfter());
			ws.abort(); // abort() does not call onClose, so trigger the reconnect ourselves.
			scheduleReconnect();
		}
	}

	/** Receives WebSocket events. A large message can arrive in several frames, so frames are buffered until "last". */
	private final class Listener implements WebSocket.Listener {

		private final StringBuilder buffer = new StringBuilder();

		@Override
		public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
			buffer.append(data);
			if (last) {
				lastMessageAt.set(Instant.now());
				String message = buffer.toString();
				buffer.setLength(0);
				try {
					parser.parse(message).ifPresent(tick -> {
						Counter.builder("tickstream.ticks.received").tag("product", tick.productId())
								.register(meterRegistry).increment();
						publisher.publish(tick);
					});
				}
				catch (RuntimeException | LinkageError e) {
					// A Kafka-side problem must not tear down the Coinbase connection:
					// an exception thrown out of onText would make the JDK close the socket.
					log.error("Failed to handle a Coinbase message", e);
				}
			}
			ws.request(1); // ask for the next message (back-pressure: one at a time)
			return null;
		}

		@Override
		public CompletionStage<?> onClose(WebSocket ws, int statusCode, String reason) {
			log.warn("Coinbase closed the connection: {} {}", statusCode, reason);
			if (socket.get() == ws) {
				scheduleReconnect();
			}
			return null;
		}

		@Override
		public void onError(WebSocket ws, Throwable error) {
			log.warn("WebSocket error", error);
			if (socket.get() == ws) {
				scheduleReconnect();
			}
		}
	}
}
