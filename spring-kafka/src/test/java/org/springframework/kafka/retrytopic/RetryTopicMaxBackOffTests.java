/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.retrytopic;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verify that the retry topic containers allow the back off configured for their topics.
 *
 * @author Soby Chacko
 *
 * @since 4.0.10
 */
@SpringJUnitConfig
class RetryTopicMaxBackOffTests {

	private static final long TWO_DAYS = Duration.ofDays(2).toMillis();

	private static final long DEFAULT_LIMIT = Duration.ofDays(1).toMillis();

	private static final long CLOCK_SKEW_TOLERANCE = Duration.ofMinutes(1).toMillis();

	@Autowired
	private KafkaListenerEndpointRegistry registry;

	@Test
	void retryContainerSubscribedToTopicsAllowsConfiguredBackOff() {
		assertThat(maxBackOff("ordersListener-retry")).isEqualTo(TWO_DAYS + CLOCK_SKEW_TOLERANCE);
		assertThat(maxBackOff("ordersListener")).isEqualTo(DEFAULT_LIMIT);
		assertThat(maxBackOff("ordersListener-dlt")).isEqualTo(DEFAULT_LIMIT);
	}

	@Test
	void retryContainerAssignedTopicPartitionsAllowsConfiguredBackOff() {
		assertThat(maxBackOff("paymentsListener-retry")).isEqualTo(TWO_DAYS + CLOCK_SKEW_TOLERANCE);
		assertThat(maxBackOff("paymentsListener")).isEqualTo(DEFAULT_LIMIT);
		assertThat(maxBackOff("paymentsListener-dlt")).isEqualTo(DEFAULT_LIMIT);
	}

	private long maxBackOff(String listenerId) {
		MessageListenerContainer container = this.registry.getListenerContainer(listenerId);
		assertThat(container).isNotNull();
		Object listener = container.getContainerProperties().getMessageListener();
		return KafkaTestUtils.getPropertyValue(listener, "maxBackoffMs", Long.class);
	}

	static class Listeners {

		@RetryableTopic(attempts = "2", backOff = @BackOff(delay = 172_800_000))
		@KafkaListener(id = "ordersListener", topics = "orders")
		void orders(String in) {
		}

		@RetryableTopic(attempts = "2", backOff = @BackOff(delay = 172_800_000))
		@KafkaListener(id = "paymentsListener", topicPartitions = @TopicPartition(topic = "payments",
				partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
		void payments(String in) {
		}

	}

	@Configuration
	@EnableKafka
	static class Config {

		@Bean
		Listeners listeners() {
			return new Listeners();
		}

		@Bean
		ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
			ConcurrentKafkaListenerContainerFactory<String, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(
					KafkaTestUtils.consumerProps("localhost:9092", "retryTopicMaxBackOff")));
			factory.setAutoStartup(false);
			return factory;
		}

		@Bean
		KafkaTemplate<String, String> kafkaTemplate() {
			return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
					KafkaTestUtils.producerProps("localhost:9092")));
		}

	}

}
