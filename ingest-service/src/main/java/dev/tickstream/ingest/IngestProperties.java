package dev.tickstream.ingest;

import java.net.URI;
import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * All settings for this service, bound from the "tickstream" prefix in application.yml.
 * Every value can be overridden with an environment variable, e.g.
 * TICKSTREAM_COINBASE_PRODUCT_IDS=BTC-USD,ETH-USD or TICKSTREAM_KAFKA_TICKS_TOPIC=ticks.
 */
@ConfigurationProperties(prefix = "tickstream")
public record IngestProperties(Coinbase coinbase, Kafka kafka) {

	public record Coinbase(
			boolean enabled,
			URI url,
			List<String> productIds,
			Duration staleAfter,
			Duration maxBackoff) {
	}

	public record Kafka(String ticksTopic) {
	}
}
