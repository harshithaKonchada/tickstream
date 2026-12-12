package dev.tickstream.ingest;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a raw Coinbase WebSocket message into a {@link Tick}.
 * Only "ticker" messages are ticks; "subscriptions", "heartbeat" and "error" messages are not.
 */
@Component
public class CoinbaseMessageParser {

	private static final Logger log = LoggerFactory.getLogger(CoinbaseMessageParser.class);

	private final JsonMapper jsonMapper;

	public CoinbaseMessageParser(JsonMapper jsonMapper) {
		this.jsonMapper = jsonMapper;
	}

	public Optional<Tick> parse(String message) {
		try {
			JsonNode node = jsonMapper.readTree(message);
			String type = node.path("type").asString("");
			if ("error".equals(type)) {
				log.warn("Coinbase sent an error: {}", message);
				return Optional.empty();
			}
			if (!"ticker".equals(type)) {
				return Optional.empty();
			}
			return Optional.of(new Tick(
					node.path("product_id").asString(),
					new BigDecimal(node.path("price").asString()),
					new BigDecimal(node.path("last_size").asString("0")),
					Instant.parse(node.path("time").asString()),
					node.path("sequence").asLong()));
		}
		catch (RuntimeException e) {
			// A malformed message must never kill the stream: log it and move on.
			log.warn("Could not parse Coinbase message: {}", message, e);
			return Optional.empty();
		}
	}
}
