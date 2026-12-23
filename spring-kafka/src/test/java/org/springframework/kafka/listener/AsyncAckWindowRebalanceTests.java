/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.mock;

/**
 * Tests for bounded cross-poll acknowledgments.
 *
 * @author Jaewook Kim
 */
class AsyncAckWindowRebalanceTests {

	@Test
	@SuppressWarnings("unchecked")
	void anImmediateCommitDoesNotBlockAnAckFromAnotherThread() throws Exception {
		var first = new TopicPartition("concurrent", 0);
		var second = new TopicPartition("concurrent", 1);
		Consumer<String, String> consumer = mock();
		ConsumerFactory<String, String> factory = mock();
		given(factory.getConfigurationProperties()).willReturn(Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1));
		given(factory.createConsumer(eq("test"), eq("reader"), isNull(), any())).willReturn(consumer);
		given(consumer.position(any(TopicPartition.class))).willReturn(8L);
		given(consumer.poll(any(Duration.class)))
				.willReturn(new ConsumerRecords<>(Map.of(first, List.of(new ConsumerRecord<>("concurrent", 0, 3L,
						"k", "a"))), Map.of()))
				.willReturn(new ConsumerRecords<>(Map.of(second, List.of(new ConsumerRecord<>("concurrent", 1, 7L,
						"k", "b"))), Map.of()))
				.willAnswer(inv -> {
					Thread.sleep(20);
					return ConsumerRecords.empty();
				});
		var pending = new CompletableFuture<Acknowledgment>();
		var release = new CountDownLatch(1);
		BlockingQueue<Map<TopicPartition, OffsetAndMetadata>> commits = new LinkedBlockingQueue<>();
		willAnswer(inv -> {
			Map<TopicPartition, OffsetAndMetadata> offsets = inv.getArgument(0);
			commits.add(offsets);
			if (offsets.containsKey(second)) {
				assertThat(release.await(15, TimeUnit.SECONDS)).isTrue();
			}
			return null;
		}).given(consumer).commitSync(anyMap(), any(Duration.class));
		var properties = properties(first.topic());
		properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
		properties.setMessageListener((AcknowledgingMessageListener<String, String>) (record, ack) -> {
			if (record.partition() == 0) {
				pending.complete(ack);
			}
			else {
				ack.acknowledge();
			}
		});
		var container = new KafkaMessageListenerContainer<>(factory, properties);
		container.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
		container.start();
		try {
			assertThat(commits.poll(10, TimeUnit.SECONDS))
					.containsExactlyEntriesOf(Map.of(second, new OffsetAndMetadata(8)));
			var ack = pending.get(10, TimeUnit.SECONDS);
			CompletableFuture.runAsync(ack::acknowledge).get(5, TimeUnit.SECONDS);
			assertThat(commits).isEmpty();
			release.countDown();
			assertThat(commits.poll(10, TimeUnit.SECONDS))
					.containsExactlyEntriesOf(Map.of(first, new OffsetAndMetadata(4)));
		}
		finally {
			release.countDown();
			container.stop();
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	@SuppressWarnings("unchecked")
	void aLateAckCannotCommitTheSameOffsetForANewAssignment(boolean lost) throws Exception {
		var tp = new TopicPartition("reassigned", 0);
		var records = new ConsumerRecords<>(Map.of(tp, List.of(new ConsumerRecord<>(tp.topic(), 0, 5L, "k", "v"))),
				Map.<TopicPartition, OffsetAndMetadata>of());
		Consumer<String, String> consumer = mock();
		ConsumerFactory<String, String> factory = mock();
		var callback = new AtomicReference<ConsumerRebalanceListener>();
		BlockingQueue<Runnable> events = new LinkedBlockingQueue<>();
		BlockingQueue<Acknowledgment> deliveries = new LinkedBlockingQueue<>();
		var position = new AtomicLong(5L);
		var attempts = new AtomicInteger();
		given(factory.getConfigurationProperties()).willReturn(Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1));
		given(factory.createConsumer(eq("test"), eq("reader"), isNull(), any())).willReturn(consumer);
		given(consumer.assignment()).willReturn(Set.of(tp));
		given(consumer.position(tp)).willReturn(6L);
		willAnswer(inv -> {
			callback.set(inv.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		given(consumer.poll(any(Duration.class))).willAnswer(inv -> {
			var event = events.poll(50, TimeUnit.MILLISECONDS);
			if (event == null) {
				return ConsumerRecords.empty();
			}
			event.run();
			return records;
		});
		willAnswer(inv -> {
			Map<TopicPartition, OffsetAndMetadata> commits = inv.getArgument(0);
			if (attempts.getAndIncrement() == 0) {
				throw new WakeupException();
			}
			position.set(commits.get(tp).offset());
			return null;
		}).given(consumer).commitSync(anyMap(), any(Duration.class));
		var properties = properties(tp.topic());
		properties.setMessageListener((AcknowledgingMessageListener<String, String>)
				(record, ack) -> deliveries.add(ack));
		var container = new KafkaMessageListenerContainer<>(factory, properties);
		container.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
		events.add(() -> callback.get().onPartitionsAssigned(List.of(tp)));
		container.start();
		try {
			var original = deliveries.poll(10, TimeUnit.SECONDS);
			assertThat(original).isNotNull();
			events.add(() -> {
				if (lost) {
					callback.get().onPartitionsLost(List.of(tp));
				}
				else {
					callback.get().onPartitionsRevoked(List.of(tp));
				}
				callback.get().onPartitionsAssigned(List.of(tp));
			});
			var replay = deliveries.poll(10, TimeUnit.SECONDS);
			assertThat(replay).isNotNull();
			original.acknowledge();
			await().during(Duration.ofMillis(200)).until(() -> position.get() == 5);
			replay.acknowledge();
			await().until(() -> position.get() == 6);
			assertThat(attempts.get()).isEqualTo(2);
		}
		finally {
			container.stop();
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { true, false })
	@SuppressWarnings("unchecked")
	void aFullWindowPausesTheConsumerAgainAfterARebalance(boolean keepsAnotherPartition) throws Exception {
		var tp = new TopicPartition("refilled", 0);
		var kept = new TopicPartition("refilled", 1);
		Consumer<String, String> consumer = mock();
		ConsumerFactory<String, String> factory = mock();
		var callback = new AtomicReference<ConsumerRebalanceListener>();
		BlockingQueue<Runnable> events = new LinkedBlockingQueue<>();
		BlockingQueue<Acknowledgment> deliveries = new LinkedBlockingQueue<>();
		Set<TopicPartition> assigned = ConcurrentHashMap.newKeySet();
		Set<TopicPartition> paused = ConcurrentHashMap.newKeySet();
		var next = new AtomicLong(5L);
		var committed = new AtomicLong(5L);
		given(factory.getConfigurationProperties()).willReturn(Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1));
		given(factory.createConsumer(eq("test"), eq("reader"), isNull(), any())).willReturn(consumer);
		given(consumer.assignment()).willAnswer(inv -> Set.copyOf(assigned));
		given(consumer.paused()).willAnswer(inv -> Set.copyOf(paused));
		given(consumer.position(any(TopicPartition.class))).willAnswer(inv -> next.get());
		willAnswer(inv -> paused.addAll(inv.getArgument(0))).given(consumer).pause(any());
		willAnswer(inv -> paused.removeAll(inv.<Collection<TopicPartition>>getArgument(0)))
				.given(consumer).resume(any());
		willAnswer(inv -> {
			callback.set(inv.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		given(consumer.poll(any(Duration.class))).willAnswer(inv -> {
			var event = events.poll();
			if (event != null) {
				event.run();
			}
			if (!assigned.contains(tp) || paused.contains(tp) || next.get() > 20) {
				Thread.sleep(20);
				return ConsumerRecords.empty();
			}
			return new ConsumerRecords<>(Map.of(tp, List.of(new ConsumerRecord<>(tp.topic(), 0,
					next.getAndIncrement(), "k", "v"))), Map.<TopicPartition, OffsetAndMetadata>of());
		});
		willAnswer(inv -> {
			Map<TopicPartition, OffsetAndMetadata> commits = inv.getArgument(0);
			committed.set(commits.get(tp).offset());
			return null;
		}).given(consumer).commitSync(anyMap(), any(Duration.class));
		var properties = properties(tp.topic());
		properties.setAsyncAcksMaxInFlight(1);
		properties.setPollTimeoutWhilePaused(Duration.ofMillis(20));
		properties.setMessageListener((AcknowledgingMessageListener<String, String>)
				(record, ack) -> deliveries.add(ack));
		var container = new KafkaMessageListenerContainer<>(factory, properties);
		events.add(() -> {
			List<TopicPartition> initial = keepsAnotherPartition ? List.of(tp, kept) : List.of(tp);
			assigned.addAll(initial);
			callback.get().onPartitionsAssigned(initial);
		});
		container.start();
		try {
			assertThat(deliveries.poll(10, TimeUnit.SECONDS)).isNotNull();
			await().until(() -> paused.contains(tp));
			events.add(() -> {
				// the broker gives the partition back; the consumer forgets that it was paused
				assigned.remove(tp);
				paused.remove(tp);
				callback.get().onPartitionsRevoked(List.of(tp));
				next.set(committed.get());
				assigned.add(tp);
				callback.get().onPartitionsAssigned(List.of(tp));
			});
			var replay = deliveries.poll(10, TimeUnit.SECONDS);
			assertThat(replay).isNotNull();
			assertThat(deliveries.poll(300, TimeUnit.MILLISECONDS)).isNull();
			// nothing was fetched beyond the delivery that filled the window
			assertThat(next.get()).isEqualTo(6);
			replay.acknowledge();
			assertThat(deliveries.poll(10, TimeUnit.SECONDS)).isNotNull();
			assertThat(committed.get()).isEqualTo(6);
		}
		finally {
			container.stop();
		}
	}

	private ContainerProperties properties(String topic) {
		var properties = new ContainerProperties(topic);
		properties.setClientId("reader");
		properties.setGroupId("test");
		properties.setAssignmentCommitOption(ContainerProperties.AssignmentCommitOption.NEVER);
		properties.setAckMode(ContainerProperties.AckMode.MANUAL);
		properties.setAsyncAcks(true);
		properties.setAsyncAcksMaxInFlight(2);
		return properties;
	}

}
