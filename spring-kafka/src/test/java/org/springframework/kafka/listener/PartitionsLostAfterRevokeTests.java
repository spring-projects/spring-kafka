/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.core.ConsumerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@code onPartitionsLost()} called with partitions the container has
 * already revoked (KAFKA-21455).
 *
 * @author SeongHun Na
 * @author Soby Chacko
 *
 * @since 4.0.10
 */
class PartitionsLostAfterRevokeTests {

	private final TopicPartition tp0 = new TopicPartition("lost-after-revoke", 0);

	private final TopicPartition tp1 = new TopicPartition("lost-after-revoke", 1);

	private final Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();

	private final AtomicReference<ConsumerRebalanceListener> rebalanceListener = new AtomicReference<>();

	private final List<String> callbacks = new CopyOnWriteArrayList<>();

	private final AtomicInteger pollCount = new AtomicInteger();

	@Test
	void partitionsRevokedByUnsubscribeAreNotReportedLostOnClose() throws Exception {
		CountDownLatch polled = new CountDownLatch(2);
		Consumer<Integer, String> consumer = consumer(polled);
		// what the KIP-848 consumer does before kafka-clients 4.5.0: unsubscribe() revokes,
		// close() then reports the same partitions as lost
		List<TopicPartition> revokedOnUnsubscribe = new ArrayList<>();
		willAnswer(inv -> {
			revokedOnUnsubscribe.addAll(this.assigned);
			this.assigned.clear();
			this.rebalanceListener.get().onPartitionsRevoked(revokedOnUnsubscribe);
			return null;
		}).given(consumer).unsubscribe();
		willAnswer(inv -> {
			this.rebalanceListener.get().onPartitionsLost(revokedOnUnsubscribe);
			return null;
		}).given(consumer).close();

		KafkaMessageListenerContainer<Integer, String> container = container(consumer);
		container.start();
		assertThat(polled.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		assertThat(this.callbacks).containsExactly(
				"assigned [lost-after-revoke-0, lost-after-revoke-1]",
				"revokedBeforeCommit [lost-after-revoke-0, lost-after-revoke-1]",
				"revokedAfterCommit [lost-after-revoke-0, lost-after-revoke-1]");
	}

	@Test
	void partitionsStillAssignedAreReportedLost() throws Exception {
		CountDownLatch lost = new CountDownLatch(1);
		Consumer<Integer, String> consumer = consumer(new CountDownLatch(0));
		willAnswer(inv -> {
			Thread.sleep(20);
			int poll = this.pollCount.getAndIncrement();
			if (poll == 0) {
				this.assigned.addAll(List.of(this.tp0, this.tp1));
				this.rebalanceListener.get().onPartitionsAssigned(List.of(this.tp0, this.tp1));
			}
			else if (poll == 1) {
				// the member was fenced, so the partitions are lost without a revocation
				this.assigned.clear();
				this.rebalanceListener.get().onPartitionsLost(List.of(this.tp0, this.tp1));
				lost.countDown();
			}
			return ConsumerRecords.empty();
		}).given(consumer).poll(any(Duration.class));

		KafkaMessageListenerContainer<Integer, String> container = container(consumer);
		container.start();
		assertThat(lost.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		assertThat(this.callbacks).containsExactly(
				"assigned [lost-after-revoke-0, lost-after-revoke-1]",
				"lost [lost-after-revoke-0, lost-after-revoke-1]",
				"revokedBeforeCommit [lost-after-revoke-0, lost-after-revoke-1]",
				"revokedAfterCommit [lost-after-revoke-0, lost-after-revoke-1]");
	}

	@SuppressWarnings("unchecked")
	private Consumer<Integer, String> consumer(CountDownLatch polled) {
		Consumer<Integer, String> consumer = mock();
		given(consumer.assignment()).willReturn(this.assigned);
		willAnswer(inv -> {
			this.rebalanceListener.set(inv.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		given(consumer.poll(any(Duration.class))).willAnswer(inv -> {
			Thread.sleep(20);
			if (this.pollCount.getAndIncrement() == 0) {
				this.assigned.addAll(List.of(this.tp0, this.tp1));
				this.rebalanceListener.get().onPartitionsAssigned(List.of(this.tp0, this.tp1));
			}
			polled.countDown();
			return ConsumerRecords.empty();
		});
		return consumer;
	}

	private KafkaMessageListenerContainer<Integer, String> container(Consumer<Integer, String> consumer) {
		ConsumerFactory<Integer, String> consumerFactory = mock();
		given(consumerFactory.createConsumer(eq("lost-group"), eq("lost-client"), isNull(), any()))
				.willReturn(consumer);
		given(consumerFactory.getConfigurationProperties()).willReturn(new HashMap<>());
		ContainerProperties properties = new ContainerProperties(this.tp0.topic());
		properties.setGroupId("lost-group");
		properties.setClientId("lost-client");
		properties.setPollTimeout(20);
		properties.setMessageListener((MessageListener<Integer, String>) record -> { });
		properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {

			@Override
			public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
				record("assigned", partitions);
			}

			@Override
			public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer,
					Collection<TopicPartition> partitions) {

				record("revokedBeforeCommit", partitions);
			}

			@Override
			public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer,
					Collection<TopicPartition> partitions) {

				record("revokedAfterCommit", partitions);
			}

			@Override
			public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
				record("lost", partitions);
			}

		});
		return new KafkaMessageListenerContainer<>(consumerFactory, properties);
	}

	private void record(String callback, Collection<TopicPartition> partitions) {
		if (!partitions.isEmpty()) {
			this.callbacks.add(callback + " " + partitions.stream().map(TopicPartition::toString).sorted().toList());
		}
	}

}
