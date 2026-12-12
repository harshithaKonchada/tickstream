package dev.tickstream.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class CoinbaseMessageParserTest {

	private final CoinbaseMessageParser parser = new CoinbaseMessageParser(JsonMapper.builder().build());

	@Test
	void parsesTickerMessage() {
		String message = """
				{"type":"ticker","sequence":123456,"product_id":"BTC-USD","price":"97123.45",
				 "last_size":"0.0021","time":"2026-12-12T10:15:30.123456Z","side":"buy"}
				""";

		assertThat(parser.parse(message)).contains(new Tick(
				"BTC-USD", new BigDecimal("97123.45"), new BigDecimal("0.0021"),
				Instant.parse("2026-12-12T10:15:30.123456Z"), 123456L));
	}

	@Test
	void ignoresNonTickerMessages() {
		assertThat(parser.parse("{\"type\":\"subscriptions\",\"channels\":[]}")).isEmpty();
		assertThat(parser.parse("{\"type\":\"heartbeat\",\"product_id\":\"BTC-USD\"}")).isEmpty();
	}

	@Test
	void survivesMalformedInput() {
		assertThat(parser.parse("not json")).isEmpty();
		assertThat(parser.parse("{\"type\":\"ticker\",\"price\":\"abc\"}")).isEmpty();
	}
}
