/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.mock;

/**
 * @author Mansur Akhmadi
 *
 * @since 4.2
 */
@EmbeddedKafka(topics = { SubBatchPerPartitionRemainingRecordsTests.TOPIC,
		SubBatchPerPartitionRemainingRecordsTests.ASYNC_TOPIC }, partitions = 2)
class SubBatchPerPartitionRemainingRecordsTests {

	static final String TOPIC = "subBatchRemaining";

	static final String ASYNC_TOPIC = "subBatchRemainingAsync";

	private static final TopicPartition TP0 = new TopicPartition("foo", 0);

	private static final TopicPartition TP1 = new TopicPartition("foo", 1);

	private static final TopicPartition TP2 = new TopicPartition("foo", 2);

	private static final RuntimeException REMAINING = new BatchListenerFailedException("Fails on the second record", 1);

	private static final RuntimeException FULL_RETRY = new IllegalStateException("Fails without an index");

	@Test
	void remainingRecordsAreRedeliveredBeforeTheNextSubBatch() throws Exception {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		KafkaTemplate<Integer, String> template = templateWithRecords(broker, TOPIC);
		List<List<String>> deliveries = new CopyOnWriteArrayList<>();
		ContainerProperties containerProps = new ContainerProperties(TOPIC);
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) records -> {
			deliveries.add(values(records));
			if (deliveries.size() == 1 || deliveries.size() == 3) {
				throw new BatchListenerFailedException("Each sub batch fails once", 1);
			}
		});
		KafkaMessageListenerContainer<Integer, String> container = container(new DefaultKafkaConsumerFactory<>(
				KafkaTestUtils.consumerProps(broker, TOPIC, false)), containerProps);
		container.start();
		try {
			await().atMost(Duration.ofSeconds(30)).until(() -> deliveries.size() == 4);
			String first = deliveries.get(0).get(0).substring(0, 1);
			String second = "0".equals(first) ? "1" : "0";
			assertThat(deliveries).containsExactly(
					List.of(first + ":0", first + ":1", first + ":2"),
					List.of(first + ":1", first + ":2"),
					List.of(second + ":0", second + ":1", second + ":2"),
					List.of(second + ":1", second + ":2"));

			template.send(TOPIC, 0, null, "0:3").get();

			await().atMost(Duration.ofSeconds(30)).until(() -> deliveries.contains(List.of("0:3")));
			await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
				assertThat(committedOffset(broker, TOPIC, 0)).isEqualTo(4L);
				assertThat(committedOffset(broker, TOPIC, 1)).isEqualTo(3L);
			});
		}
		finally {
			container.stop();
			template.destroy();
		}
	}

	@Test
	void pendingAcksOfAnotherSubBatchSurviveRedelivery() throws Exception {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		KafkaTemplate<Integer, String> template = templateWithRecords(broker, ASYNC_TOPIC);
		List<List<String>> deliveries = new CopyOnWriteArrayList<>();
		AtomicReference<Acknowledgment> pendingAck = new AtomicReference<>();
		ContainerProperties containerProps = new ContainerProperties(ASYNC_TOPIC);
		containerProps.setAckMode(AckMode.MANUAL);
		containerProps.setAsyncAcks(true);
		containerProps.setMessageListener((BatchAcknowledgingMessageListener<Integer, String>) (records, ack) -> {
			deliveries.add(values(records));
			switch (deliveries.size()) {
				case 1 -> pendingAck.set(ack);
				case 2 -> throw new BatchListenerFailedException("The second sub batch fails once", 1);
				default -> ack.acknowledge();
			}
		});
		KafkaMessageListenerContainer<Integer, String> container = container(new DefaultKafkaConsumerFactory<>(
				KafkaTestUtils.consumerProps(broker, ASYNC_TOPIC, false)), containerProps);
		container.start();
		try {
			await().atMost(Duration.ofSeconds(30)).until(() -> deliveries.size() == 3);
			int pending = Integer.parseInt(deliveries.get(0).get(0).substring(0, 1));
			await().atMost(Duration.ofSeconds(30))
					.untilAsserted(() -> assertThat(committedOffset(broker, ASYNC_TOPIC, 1 - pending)).isEqualTo(3L));
			assertThat(committedOffset(broker, ASYNC_TOPIC, pending)).isEqualTo(-1L);
			// Still tracked, so the consumer stays paused until they are acknowledged
			assertThat(KafkaTestUtils.getPropertyValue(container, "listenerConsumer.offsetsInThisBatch"))
					.isEqualTo(Map.of(new TopicPartition(ASYNC_TOPIC, pending), List.of(0L, 1L, 2L)));

			pendingAck.get().acknowledge();

			await().atMost(Duration.ofSeconds(30))
					.untilAsserted(() -> assertThat(committedOffset(broker, ASYNC_TOPIC, pending)).isEqualTo(3L));
			template.send(ASYNC_TOPIC, 0, null, "0:3").get();
			await().atMost(Duration.ofSeconds(30)).until(() -> deliveries.contains(List.of("0:3")));
		}
		finally {
			container.stop();
			template.destroy();
		}
	}

	@Test
	void subBatchRevokedWhileRecordsRemainIsNotDelivered() {
		List<List<String>> deliveries = deliveriesWithRebalance(REMAINING, false, rebalancer -> {
			rebalancer.onPartitionsRevoked(List.of(TP1));
			return ConsumerRecords.empty();
		}, 3);
		assertThat(deliveries).containsExactly(List.of("0:0", "0:1"), List.of("0:1"), List.of("2:0", "2:1"));
	}

	@Test
	void subBatchRevokedDuringFullBatchRetryIsNotDelivered() {
		List<List<String>> deliveries = deliveriesWithRebalance(FULL_RETRY, false, rebalancer -> {
			rebalancer.onPartitionsRevoked(List.of(TP1));
			return ConsumerRecords.empty();
		}, 3);
		assertThat(deliveries).containsExactly(List.of("0:0", "0:1"), List.of("0:0", "0:1"), List.of("2:0", "2:1"));
	}

	@Test
	void revokedSubBatchIsStillDeliveredWithAutoCommit() {
		Rebalance rebalance = rebalancer -> {
			rebalancer.onPartitionsRevoked(List.of(TP1));
			return ConsumerRecords.empty();
		};
		assertThat(deliveriesWithRebalance(REMAINING, true, rebalance, 4)).containsExactly(
				List.of("0:0", "0:1"), List.of("0:1"), List.of("1:0", "1:1"), List.of("2:0", "2:1"));
		assertThat(deliveriesWithRebalance(FULL_RETRY, true, rebalance, 4)).containsExactly(
				List.of("0:0", "0:1"), List.of("0:0", "0:1"), List.of("1:0", "1:1"), List.of("2:0", "2:1"));
	}

	@Test
	void otherSubBatchesAreDeliveredWhenRemainingRecordsAreRevoked() {
		TopicPartition added = new TopicPartition("foo", 3);
		AtomicBoolean addedPaused = new AtomicBoolean();
		List<List<String>> deliveries = deliveriesWithRebalance(REMAINING, false, rebalancer -> {
			rebalancer.onPartitionsRevoked(List.of(TP0));
			rebalancer.onPartitionsAssigned(List.of(added));
			addedPaused.set(rebalancer.paused().contains(added));
			return ConsumerRecords.empty();
		}, 3);
		assertThat(deliveries).containsExactly(List.of("0:0", "0:1"), List.of("1:0", "1:1"), List.of("2:0", "2:1"));
		assertThat(addedPaused).isTrue();
	}

	@Test
	void recordsPolledAfterFullRevocationAreSplit() {
		List<List<String>> deliveries = deliveriesWithRebalance(REMAINING, false, rebalancer -> {
			rebalancer.onPartitionsRevoked(List.of(TP0, TP1, TP2));
			rebalancer.onPartitionsAssigned(List.of(TP0, TP1));
			return records(TP0, TP1);
		}, 3);
		assertThat(deliveries).containsExactly(List.of("0:0", "0:1"), List.of("0:0", "0:1"), List.of("1:0", "1:1"));
	}

	/*
	 * Polls two records from each of three partitions; the first sub batch fails once
	 * and the rebalance happens in the next poll.
	 */
	@SuppressWarnings("unchecked")
	private static List<List<String>> deliveriesWithRebalance(RuntimeException failure, boolean autoCommit,
			Rebalance rebalance, int expected) {

		Consumer<Integer, String> consumer = mock(Consumer.class);
		AtomicReference<ConsumerRebalanceListener> listener = new AtomicReference<>();
		Set<TopicPartition> paused = new HashSet<>();
		willAnswer(i -> {
			listener.set(i.getArgument(1));
			listener.get().onPartitionsAssigned(List.of(TP0, TP1, TP2));
			return null;
		}).given(consumer).subscribe(anyCollection(), any(ConsumerRebalanceListener.class));
		willAnswer(i -> paused.addAll(i.getArgument(0))).given(consumer).pause(any());
		willAnswer(i -> paused.removeAll(i.<Collection<TopicPartition>>getArgument(0))).given(consumer).resume(any());
		given(consumer.paused()).willAnswer(i -> new HashSet<>(paused));
		AtomicInteger polls = new AtomicInteger();
		given(consumer.poll(any())).willAnswer(i -> switch (polls.getAndIncrement()) {
			case 0 -> records(TP0, TP1, TP2);
			case 1 -> rebalance.poll(new Rebalancer(listener.get(), paused));
			default -> {
				Thread.sleep(10);
				yield ConsumerRecords.empty();
			}
		});
		ConsumerFactory<Integer, String> consumerFactory = mock(ConsumerFactory.class);
		given(consumerFactory.createConsumer(any(), any(), any(), any())).willReturn(consumer);
		List<List<String>> deliveries = new CopyOnWriteArrayList<>();
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.getKafkaConsumerProperties()
				.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, String.valueOf(autoCommit));
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) records -> {
			deliveries.add(values(records));
			if (deliveries.size() == 1) {
				throw failure;
			}
		});
		KafkaMessageListenerContainer<Integer, String> container = container(consumerFactory, containerProps);
		container.start();
		try {
			await().atMost(Duration.ofSeconds(10)).until(() -> deliveries.size() >= expected);
			// Polls again once everything from the first poll is delivered
			int current = polls.get();
			await().atMost(Duration.ofSeconds(10)).until(() -> polls.get() > current + 2);
			assertThat(paused).isEmpty();
		}
		finally {
			container.stop();
		}
		return new ArrayList<>(deliveries);
	}

	private static KafkaMessageListenerContainer<Integer, String> container(
			ConsumerFactory<Integer, String> consumerFactory, ContainerProperties containerProps) {

		containerProps.setSubBatchPerPartition(true);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(consumerFactory, containerProps);
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(0L, 1L));
		errorHandler.setSeekAfterError(false);
		container.setCommonErrorHandler(errorHandler);
		return container;
	}

	private static KafkaTemplate<Integer, String> templateWithRecords(EmbeddedKafkaBroker broker, String topic) {
		KafkaTemplate<Integer, String> template =
				new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker)));
		for (int partition = 0; partition < 2; partition++) {
			for (int i = 0; i < 3; i++) {
				template.send(topic, partition, null, partition + ":" + i);
			}
		}
		template.flush();
		return template;
	}

	private static ConsumerRecords<Integer, String> records(TopicPartition... partitions) {
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new LinkedHashMap<>();
		for (TopicPartition tp : partitions) {
			records.put(tp, List.of(
					new ConsumerRecord<>(tp.topic(), tp.partition(), 0L, null, tp.partition() + ":0"),
					new ConsumerRecord<>(tp.topic(), tp.partition(), 1L, null, tp.partition() + ":1")));
		}
		return new ConsumerRecords<>(records, Map.of());
	}

	private static List<String> values(List<ConsumerRecord<Integer, String>> records) {
		return records.stream().map(ConsumerRecord::value).toList();
	}

	private static long committedOffset(EmbeddedKafkaBroker broker, String topic, int partition) throws Exception {
		OffsetAndMetadata offset =
				KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), topic, topic, partition);
		return offset != null ? offset.offset() : -1;
	}

	@FunctionalInterface
	private interface Rebalance {

		ConsumerRecords<Integer, String> poll(Rebalancer rebalancer);

	}

	private record Rebalancer(ConsumerRebalanceListener listener, Set<TopicPartition> paused) {

		void onPartitionsRevoked(Collection<TopicPartition> partitions) {
			this.listener.onPartitionsRevoked(partitions);
			this.paused.removeAll(partitions);
		}

		void onPartitionsAssigned(Collection<TopicPartition> partitions) {
			this.listener.onPartitionsAssigned(partitions);
		}

	}

}
