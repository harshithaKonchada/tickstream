package dev.tickstream.ingest;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/** Checks that the Spring context starts. The Coinbase connection is switched off so the test needs no network. */
@SpringBootTest(properties = "tickstream.coinbase.enabled=false")
class IngestServiceApplicationTests {

	@Test
	void contextLoads() {
	}

}
