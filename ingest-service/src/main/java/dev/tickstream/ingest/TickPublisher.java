package dev.tickstream.ingest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes ticks to Kafka. The message key is the product id (e.g. "BTC-USD"), so every tick for
 * one product lands on the same partition and stays in order. Consumers rely on that ordering.
 */
@Component
public class TickPublisher {

	private static final Logger log = LoggerFactory.getLogger(TickPublisher.class);

	private final KafkaTemplate<String, String> kafkaTemplate;
	private final JsonMapper jsonMapper;
	private final String topic;
	private final MeterRegistry meterRegistry;

	public TickPublisher(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
			IngestProperties properties, MeterRegistry meterRegistry) {
		this.kafkaTemplate = kafkaTemplate;
		this.jsonMapper = jsonMapper;
		this.topic = properties.kafka().ticksTopic();
		this.meterRegistry = meterRegistry;
	}

	public void publish(Tick tick) {
		String json = jsonMapper.writeValueAsString(tick);
		// send() is asynchronous: the producer batches messages in the background.
		kafkaTemplate.send(topic, tick.productId(), json).whenComplete((result, error) -> {
			if (error == null) {
				counter("tickstream.ticks.published", tick.productId()).increment();
			}
			else {
				counter("tickstream.ticks.publish.failed", tick.productId()).increment();
				log.error("Failed to publish tick for {}", tick.productId(), error);
			}
		});
	}

	private Counter counter(String name, String productId) {
		return Counter.builder(name).tag("product", productId).register(meterRegistry);
	}
}
