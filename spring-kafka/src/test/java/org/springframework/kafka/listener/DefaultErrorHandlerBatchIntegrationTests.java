/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DefaultErrorHandler} tests for batch listeners.
 * @author Gary Russell
 * @since 2.8
 *
 */
@EmbeddedKafka(topics = {
		DefaultErrorHandlerBatchIntegrationTests.topic1,
		DefaultErrorHandlerBatchIntegrationTests.topic1DLT,
		DefaultErrorHandlerBatchIntegrationTests.topic2,
		DefaultErrorHandlerBatchIntegrationTests.topic2DLT,
		DefaultErrorHandlerBatchIntegrationTests.topic3,
		DefaultErrorHandlerBatchIntegrationTests.topic4 },
		brokerProperties = { "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1" })
public class DefaultErrorHandlerBatchIntegrationTests {

	public static final String topic1 = "dehTopic1";

	public static final String topic1DLT = "dehTopic1-dlt";

	public static final String topic2 = "dehTopic2";

	public static final String topic2DLT = "dehTopic2-dlt";

	public static final String topic3 = "dehTopic3";

	public static final String topic4 = "dehTopic4";

	private static EmbeddedKafkaBroker embeddedKafka;

	@BeforeAll
	public static void setup() {
		embeddedKafka = EmbeddedKafkaCondition.getBroker();
	}

	@Test
	public void recoveryAndDlt() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "recoverBatch", false);
		props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1000);
		props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setPollTimeout(10_000);

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Object, Object> pf = new DefaultKafkaProducerFactory<>(senderProps);
		final KafkaOperations<Object, Object> template = new KafkaTemplate<>(pf);
		final CountDownLatch latch = new CountDownLatch(3);
		List<ConsumerRecord<Integer, String>> data = new ArrayList<>();
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) records -> {
			data.addAll(records);
			latch.countDown();
			records.forEach(rec -> {
				if (rec.value().equals("baz")) {
					throw new BatchListenerFailedException("fail", rec);
				}
			});
		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("recoverBatch");
		DeadLetterPublishingRecoverer recoverer =
				new DeadLetterPublishingRecoverer(template,
						(r, e) -> new TopicPartition(topic1DLT, r.partition()));
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 1));
		container.setCommonErrorHandler(errorHandler);
		final CountDownLatch stopLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppedEvent) {
				stopLatch.countDown();
			}
		});
		container.start();

		template.send(topic1, 0, 0, "foo");
		template.send(topic1, 0, 0, "bar");
		template.send(topic1, 0, 0, "baz");
		template.send(topic1, 0, 0, "qux");
		template.send(topic1, 0, 0, "fiz");
		AtomicReference<SendResult<Object, Object>> sendResult = new AtomicReference<>();
		CompletableFuture<SendResult<Object, Object>> future = template.send(topic1, 0, 0, "buz")
				.whenComplete((sr, thrown) -> sendResult.set(sr));
		future.get(10, TimeUnit.SECONDS);
		assertThat(sendResult.get()).isNotNull();
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(data).hasSize(13);
		assertThat(data)
				.extracting(rec -> rec.value())
				.containsExactly(
					"foo", "bar", "baz", "qux", "fiz", "buz",
					"baz", "qux", "fiz", "buz",
					"qux", "fiz", "buz");

		props.put(ConsumerConfig.GROUP_ID_CONFIG, "recoverBatch-dlt");
		DefaultKafkaConsumerFactory<Integer, String> dltcf = new DefaultKafkaConsumerFactory<>(props);
		Consumer<Integer, String> consumer = dltcf.createConsumer();
		embeddedKafka.consumeFromAnEmbeddedTopic(consumer, topic1DLT);
		ConsumerRecord<Integer, String> dltRecord = KafkaTestUtils.getSingleRecord(consumer, topic1DLT);
		assertThat(dltRecord.value()).isEqualTo("baz");
		container.stop();
		pf.destroy();
		consumer.close();
		assertThat(stopLatch.await(10, TimeUnit.SECONDS)).isTrue();
	}

	@Test
	public void recoveryFails() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "recoverBatch2", false);
		props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1000);
		props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic2);
		containerProps.setPollTimeout(10_000);

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Object, Object> pf = new DefaultKafkaProducerFactory<>(senderProps);
		final KafkaOperations<Object, Object> template = new KafkaTemplate<>(pf);
		final CountDownLatch latch = new CountDownLatch(4);
		List<ConsumerRecord<Integer, String>> data = new ArrayList<>();
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) records -> {
			data.addAll(records);
			latch.countDown();
			records.forEach(rec -> {
				if (rec.value().equals("baz")) {
					throw new BatchListenerFailedException("fail", rec);
				}
			});
		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("recoverBatch");
		final AtomicBoolean failRecovery = new AtomicBoolean(true);
		DeadLetterPublishingRecoverer recoverer =
				new DeadLetterPublishingRecoverer(template,
						(r, e) -> new TopicPartition(topic2DLT, r.partition())) {

			@Override
			public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
				if (failRecovery.getAndSet(false)) {
					throw new RuntimeException("Recovery failed");
				}
				super.accept(record, consumer, exception);
			}

		};
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 1));
		errorHandler.setResetStateOnRecoveryFailure(false);
		container.setCommonErrorHandler(errorHandler);
		final CountDownLatch stopLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppedEvent) {
				stopLatch.countDown();
			}
		});
		container.start();

		template.send(topic2, 0, 0, "foo");
		template.send(topic2, 0, 0, "bar");
		template.send(topic2, 0, 0, "baz");
		template.send(topic2, 0, 0, "qux");
		template.send(topic2, 0, 0, "fiz");
		CompletableFuture<SendResult<Object, Object>> future = template.send(topic2, 0, 0, "buz");
		future.get(10, TimeUnit.SECONDS);
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(data).hasSize(17);
		assertThat(data)
				.extracting(rec -> rec.value())
				.containsExactly(
					"foo", "bar", "baz", "qux", "fiz", "buz",
					"baz", "qux", "fiz", "buz",
					// recovery failed first time so we get the whole batch again
					"baz", "qux", "fiz", "buz",
					"qux", "fiz", "buz");

		props.put(ConsumerConfig.GROUP_ID_CONFIG, "recoverBatch2-dlt");
		DefaultKafkaConsumerFactory<Integer, String> dltcf = new DefaultKafkaConsumerFactory<>(props);
		Consumer<Integer, String> consumer = dltcf.createConsumer();
		embeddedKafka.consumeFromAnEmbeddedTopic(consumer, topic2DLT);
		ConsumerRecord<Integer, String> dltRecord = KafkaTestUtils.getSingleRecord(consumer, topic2DLT);
		assertThat(dltRecord.value()).isEqualTo("baz");
		container.stop();
		pf.destroy();
		consumer.close();
		assertThat(stopLatch.await(10, TimeUnit.SECONDS)).isTrue();
	}

	@ParameterizedTest
	@ValueSource(strings = { topic3, topic4 })
	void remainingRecordsAreNotLostWhenSeekAfterErrorIsFalse(String topic) throws Exception {
		boolean transactional = topic.equals(topic3);
		DefaultKafkaProducerFactory<Integer, String> pf =
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(embeddedKafka));
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		for (String value : List.of("foo", "bar", "baz")) {
			template.send(topic, 0, 0, value).get(10, TimeUnit.SECONDS);
		}
		DefaultKafkaProducerFactory<Integer, String> transactionalPf =
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(embeddedKafka));
		transactionalPf.setTransactionIdPrefix("noSeek-");

		String group = "noSeek-" + topic;
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, group, false);
		ContainerProperties containerProps = new ContainerProperties(topic);
		DefaultErrorHandler noSeekHandler = new DefaultErrorHandler(new FixedBackOff(0L, 2));
		noSeekHandler.setSeekAfterError(false);
		CommonErrorHandler errorHandler = noSeekHandler;
		if (transactional) {
			containerProps.setKafkaAwareTransactionManager(new KafkaTransactionManager<>(transactionalPf));
		}
		else {
			errorHandler = new CommonMixedErrorHandler(new DefaultErrorHandler(), noSeekHandler);
		}
		List<String> processed = new CopyOnWriteArrayList<>();
		AtomicBoolean fail = new AtomicBoolean(true);
		CountDownLatch latch = new CountDownLatch(1);
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) records -> {
			for (ConsumerRecord<Integer, String> record : records) {
				if (record.value().equals("bar") && fail.getAndSet(false)) {
					throw new BatchListenerFailedException("fail", record);
				}
				processed.add(record.value());
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(props), containerProps);
		container.setBeanName(group);
		container.setCommonErrorHandler(errorHandler);

		container.start();
		try {
			assertThat(latch.await(20, TimeUnit.SECONDS))
					.as("processed: %s, committed: %s", processed,
							KafkaTestUtils.getCurrentOffset(embeddedKafka.getBrokersAsString(), group, topic, 0))
					.isTrue();
			assertThat(processed).contains("bar", "baz");
		}
		finally {
			container.stop();
			pf.destroy();
			transactionalPf.destroy();
		}
	}

}
