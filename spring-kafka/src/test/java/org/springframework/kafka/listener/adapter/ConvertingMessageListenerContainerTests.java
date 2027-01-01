/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener.adapter;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ConsumerAwareMessageListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link ConvertingMessageListener} used by a listener container.
 *
 * @author Kanaiya Thacker
 */
@EmbeddedKafka(topics = { "converting.plain", "converting.ack", "converting.consumer", "converting.ackConsumer",
		"converting.filterOutside", "converting.filterInside" })
class ConvertingMessageListenerContainerTests {

	@Test
	void containerPassesSeekCallbacksToDelegate() throws Exception {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		SeekAwareListener delegate = new SeekAwareListener();
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, "converting.seek", false);
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		ContainerProperties containerProps = new ContainerProperties("converting.plain");
		containerProps.setMessageListener(new ConvertingMessageListener<>(delegate, Integer.class));
		KafkaMessageListenerContainer<String, String> container = new KafkaMessageListenerContainer<>(
				new DefaultKafkaConsumerFactory<>(consumerProps), containerProps);

		container.start();
		try {
			assertThat(delegate.assigned.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(delegate.callbacks()).hasSize(1);
		}
		finally {
			container.stop();
		}
		assertThat(delegate.callbacks()).isEmpty();
	}

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	void worksNestedWithFilteringAdapter(boolean filterOutside) throws Exception {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		CompletableFuture<Integer> received = new CompletableFuture<>();
		MessageListener<String, Integer> delegate = data -> received.complete(data.value());
		MessageListener<?, ?> listener = filterOutside
				? new FilteringMessageListenerAdapter<>(new ConvertingMessageListener<>(delegate, Integer.class),
						record -> false)
				: new ConvertingMessageListener<>(new FilteringMessageListenerAdapter<>(delegate, record -> false),
						Integer.class);
		String topic = filterOutside ? "converting.filterOutside" : "converting.filterInside";
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, topic, false);
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setMessageListener(listener);
		KafkaMessageListenerContainer<String, String> container = new KafkaMessageListenerContainer<>(
				new DefaultKafkaConsumerFactory<>(consumerProps), containerProps);
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		producerProps.put("key.serializer", StringSerializer.class);
		DefaultKafkaProducerFactory<String, String> pf = new DefaultKafkaProducerFactory<>(producerProps);
		try {
			new KafkaTemplate<>(pf).send(topic, "key", "42").get(10, TimeUnit.SECONDS);
			container.start();

			assertThat(received.get(10, TimeUnit.SECONDS)).isEqualTo(42);
		}
		finally {
			container.stop();
			pf.destroy();
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "plain", "ack", "consumer", "ackConsumer" })
	void containerDeliversConvertedRecord(String type) throws Exception {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		CompletableFuture<Integer> received = new CompletableFuture<>();
		MessageListener<String, Integer> delegate = switch (type) {
			case "plain" -> data -> received.complete(data.value());
			case "ack" -> (AcknowledgingMessageListener<String, Integer>) (data, ack) -> {
				ack.acknowledge();
				received.complete(data.value());
			};
			case "consumer" -> (ConsumerAwareMessageListener<String, Integer>) (data, consumer) -> {
				assertThat(consumer).isNotNull();
				received.complete(data.value());
			};
			default -> new AcknowledgingConsumerAwareMessageListener<String, Integer>() {

				@Override
				public void onMessage(ConsumerRecord<String, Integer> data, Acknowledgment ack, Consumer<?, ?> consumer) {
					ack.acknowledge();
					assertThat(consumer).isNotNull();
					received.complete(data.value());
				}

			};
		};
		String topic = "converting." + type;
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, topic, false);
		consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		ContainerProperties containerProps = new ContainerProperties(topic);
		if (type.startsWith("ack")) {
			containerProps.setAckMode(ContainerProperties.AckMode.MANUAL);
		}
		ConvertingMessageListener<Integer> listener = new ConvertingMessageListener<>(delegate, Integer.class);
		containerProps.setMessageListener(listener);
		KafkaMessageListenerContainer<String, String> container = new KafkaMessageListenerContainer<>(
				new DefaultKafkaConsumerFactory<>(consumerProps), containerProps);
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		producerProps.put("key.serializer", StringSerializer.class);
		DefaultKafkaProducerFactory<String, String> pf = new DefaultKafkaProducerFactory<>(producerProps);
		try {
			new KafkaTemplate<>(pf).send(topic, "key", "42").get(10, TimeUnit.SECONDS);
			container.start();

			assertThat(received.get(10, TimeUnit.SECONDS)).isEqualTo(42);
		}
		finally {
			container.stop();
			pf.destroy();
		}
	}

	private static final class SeekAwareListener extends AbstractConsumerSeekAware
			implements MessageListener<String, Integer> {

		final CountDownLatch assigned = new CountDownLatch(1);

		@Override
		public void onMessage(ConsumerRecord<String, Integer> data) {
		}

		@Override
		public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
			super.onPartitionsAssigned(assignments, callback);
			this.assigned.countDown();
		}

		Map<ConsumerSeekCallback, List<TopicPartition>> callbacks() {
			return getCallbacksAndTopics();
		}

	}

}
