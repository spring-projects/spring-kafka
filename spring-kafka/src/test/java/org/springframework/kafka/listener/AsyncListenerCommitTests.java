/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.springframework.kafka.listener.adapter.HandlerAdapter;
import org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter;
import org.springframework.kafka.mock.MockConsumerFactory;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.messaging.handler.invocation.InvocableHandlerMethod;
import org.springframework.util.backoff.FixedBackOff;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsyncListenerCommitTests {

	private final CompletableFuture<Void> first = new CompletableFuture<>();

	private final CompletableFuture<Void> second = new CompletableFuture<>();

	private final CompletableFuture<Void> bothDelivered = new CompletableFuture<>();

	private final AtomicInteger firstDeliveries = new AtomicInteger();

	private boolean failRetry;

	public CompletableFuture<Void> listen(ConsumerRecord<String, String> record) {
		if (record.offset() == 0) {
			return this.firstDeliveries.incrementAndGet() == 1 || this.failRetry ? this.first
					: CompletableFuture.completedFuture(null);
		}
		this.bothDelivered.complete(null);
		return this.second;
	}

	@ParameterizedTest
	@CsvSource({ "false,false", "true,false", "false,true", "true,true" })
	void failedRecordIsNotCommittedBeforeRetry(boolean secondCompletesFirst, boolean failOnRetry) throws Exception {
		this.failRetry = failOnRetry;
		var partition = new TopicPartition("input", 0);
		var committedAfterRetry = new CompletableFuture<Long>();
		var consumer = new MockConsumer<String, String>("earliest") {
			@Override
			public synchronized ConsumerRecords<String, String> poll(Duration timeout) {
				var committed = committed(Set.of(partition)).get(partition);
				if (committed != null && committed.offset() == 2) {
					committedAfterRetry.complete(committed.offset());
				}
				if (assignment().contains(partition) && !paused().contains(partition)) {
					for (long offset = position(partition); offset < 2; offset++) {
						addRecord(new ConsumerRecord<>("input", 0, offset, null, "value"));
					}
				}
				return super.poll(timeout);
			}
		};
		consumer.updateBeginningOffsets(Map.of(partition, 0L));
		var method = getClass().getMethod("listen", ConsumerRecord.class);
		var adapter = new RecordMessagingMessageListenerAdapter<String, String>(this, method);
		adapter.setHandlerMethod(new HandlerAdapter(new InvocableHandlerMethod(this, method)));
		var properties = new ContainerProperties(new TopicPartitionOffset("input", 0));
		properties.setGroupId("group");
		properties.setMessageListener(adapter);
		var container = new KafkaMessageListenerContainer<>(new MockConsumerFactory<>(() -> consumer), properties);
		var committedAtFailure = new CompletableFuture<Long>();
		var recovered = new AtomicInteger();
		var handler = new DefaultErrorHandler((record, ex) -> recovered.incrementAndGet(), new FixedBackOff(0, 1));
		handler.setRetryListeners((record, ex, attempt) -> {
			var committed = consumer.committed(Set.of(partition)).get(partition);
			if (attempt == 1) {
				committedAtFailure.complete(committed == null ? -1L : committed.offset());
			}
		});
		container.setCommonErrorHandler(handler);
		try {
			container.start();
			this.bothDelivered.get(10, TimeUnit.SECONDS);
			if (secondCompletesFirst) {
				this.second.complete(null);
			}
			this.first.completeExceptionally(new IllegalStateException("listener failed"));
			long offset = committedAtFailure.get(10, TimeUnit.SECONDS);
			assertTrue(offset <= 0, "Committed offset before first retry: " + offset);
			this.second.complete(null);
			assertEquals(2L, committedAfterRetry.get(10, TimeUnit.SECONDS));
			assertEquals(2, this.firstDeliveries.get());
			assertEquals(failOnRetry ? 1 : 0, recovered.get());
		}
		finally {
			container.stop();
		}
	}

}
