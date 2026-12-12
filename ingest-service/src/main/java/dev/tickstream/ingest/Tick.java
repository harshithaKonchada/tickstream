package dev.tickstream.ingest;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * One trade-price update, in our own format. This is the JSON contract on the Kafka "ticks" topic,
 * so downstream services never depend on Coinbase's message shape.
 */
public record Tick(
		String productId,
		BigDecimal price,
		BigDecimal size,
		Instant time,
		long sequence) {
}
