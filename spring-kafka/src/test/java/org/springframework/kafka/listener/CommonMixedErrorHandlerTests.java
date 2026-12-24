/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * @author Gary Russell
 * @author Cobi Eun
 * @author WooSeung Kim
 * @since 2.8
 *
 */
public class CommonMixedErrorHandlerTests {

	private static final TopicPartition TP = new TopicPartition("topic", 0);

	@Test
	void handleBatchAndReturnRemainingShouldReturnRemainingFromBatchHandler() {
		DefaultErrorHandler recordHandler = noSeekErrorHandler();
		DefaultErrorHandler batchHandler = noSeekErrorHandler();
		CommonMixedErrorHandler mixed = new CommonMixedErrorHandler(recordHandler, batchHandler);
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		ContainerProperties properties = new ContainerProperties("topic");
		properties.setSyncCommitTimeout(Duration.ofSeconds(1));
		given(container.getContainerProperties()).willReturn(properties);
		given(container.isRunning()).willReturn(true);

		try {
			ConsumerRecords<String, String> remaining = mixed.handleBatchAndReturnRemaining(
					new BatchListenerFailedException("failure", 1), threeRecords(), consumer, container, () -> { });
			assertThat(remaining.count()).isEqualTo(2);
			assertThat(remaining.records(TP)).extracting(ConsumerRecord::offset).containsExactly(1L, 2L);
			verify(consumer, never()).seek(any(), anyLong());
			verify(consumer, never()).seek(any(), any(OffsetAndMetadata.class));
			ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> offsets = ArgumentCaptor.captor();
			verify(consumer).commitSync(offsets.capture(), eq(Duration.ofSeconds(1)));
			assertThat(offsets.getValue().get(TP).offset()).isEqualTo(1L);
		}
		finally {
			mixed.clearThreadState();
		}
	}

	@Test
	void handleBatchAndReturnRemainingShouldDelegateToBatchHandlerOnlyAndReturnItsResultAsIs() {
		CommonErrorHandler record = mock(CommonErrorHandler.class);
		CommonErrorHandler batch = mock(CommonErrorHandler.class);
		CommonMixedErrorHandler mixed = new CommonMixedErrorHandler(record, batch);
		Exception exception = new BatchListenerFailedException("failure", 1);
		ConsumerRecords<String, String> data = threeRecords();
		ConsumerRecords<String, String> remaining = threeRecords();
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		Runnable invokeListener = mock(Runnable.class);
		given(batch.<String, String>handleBatchAndReturnRemaining(exception, data, consumer, container, invokeListener))
				.willReturn(remaining);

		assertThat(mixed.handleBatchAndReturnRemaining(exception, data, consumer, container, invokeListener))
				.isSameAs(remaining);
		verify(batch).handleBatchAndReturnRemaining(same(exception), same(data), same(consumer), same(container),
				same(invokeListener));
		verifyNoInteractions(record);
	}

	@ParameterizedTest
	@CsvSource({ "true, false", "false, true", "true, true", "false, false" })
	void remainingBatchRecordsAreRedeliveredForAnySeekAfterErrorCombination(boolean recordHandlerSeeks,
			boolean batchHandlerSeeks) throws InterruptedException {

		DefaultErrorHandler recordHandler = new DefaultErrorHandler(new FixedBackOff(0, 1));
		recordHandler.setSeekAfterError(recordHandlerSeeks);
		DefaultErrorHandler batchHandler = new DefaultErrorHandler(new FixedBackOff(0, 1));
		batchHandler.setSeekAfterError(batchHandlerSeeks);
		AtomicLong position = new AtomicLong();
		Consumer<String, String> consumer = mock();
		given(consumer.poll(any())).willAnswer(invocation -> {
			List<ConsumerRecord<String, String>> polled = threeRecords().records(TP).stream()
					.filter(record -> record.offset() >= position.get())
					.toList();
			if (polled.isEmpty()) {
				Thread.sleep(10);
				return ConsumerRecords.empty();
			}
			position.set(3);
			return new ConsumerRecords<>(Map.of(TP, polled), Map.of());
		});
		willAnswer(invocation -> {
			position.set(invocation.getArgument(1));
			return null;
		}).given(consumer).seek(any(), anyLong());
		ConsumerFactory<String, String> consumerFactory = mock();
		given(consumerFactory.createConsumer(any(), any(), any(), any())).willReturn(consumer);
		ContainerProperties properties = new ContainerProperties(new TopicPartitionOffset("topic", 0));
		properties.setGroupId("group");
		List<List<Long>> deliveries = new CopyOnWriteArrayList<>();
		CountDownLatch redelivered = new CountDownLatch(2);
		properties.setMessageListener((BatchMessageListener<String, String>) records -> {
			deliveries.add(records.stream().map(ConsumerRecord::offset).toList());
			redelivered.countDown();
			if (deliveries.size() == 1) {
				throw new BatchListenerFailedException("failure", 1);
			}
		});
		KafkaMessageListenerContainer<String, String> container =
				new KafkaMessageListenerContainer<>(consumerFactory, properties);
		container.setCommonErrorHandler(new CommonMixedErrorHandler(recordHandler, batchHandler));

		container.start();
		try {
			assertThat(redelivered.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(deliveries).containsExactly(List.of(0L, 1L, 2L), List.of(1L, 2L));
		}
		finally {
			container.stop();
		}
	}

	@Test
	void testMixed() {
		CommonErrorHandler record = mock(CommonErrorHandler.class);
		CommonErrorHandler batch = mock(CommonErrorHandler.class);
		CommonMixedErrorHandler mixed = new CommonMixedErrorHandler(record, batch);
		mixed.handleBatch(null, null, null, null, null);
		verify(batch).handleBatch(null, null, null, null, null);
		mixed.handleOne(null, null, null, null);
		verify(record).handleOne(null, null, null, null);
		mixed.handleRemaining(null, null, null, null);
		verify(record).handleRemaining(null, null, null, null);
		mixed.handleOtherException(null, null, null, false);
		verify(record).handleOtherException(null, null, null, false);
		mixed.handleOtherException(null, null, null, true);
		verify(batch).handleOtherException(null, null, null, true);
		verifyNoMoreInteractions(record);
		verifyNoMoreInteractions(batch);
	}

	@Test
	void onPartitionsAssignedShouldBeForwardedToBothHandlers() {
		CommonErrorHandler record = mock();
		CommonErrorHandler batch = mock();
		CommonMixedErrorHandler mixed = new CommonMixedErrorHandler(record, batch);
		Consumer<?, ?> consumer = mock();
		List<TopicPartition> partitions = List.of(TP);
		Runnable publishPause = () -> { };
		mixed.onPartitionsAssigned(consumer, partitions, publishPause);
		verify(batch).onPartitionsAssigned(same(consumer), same(partitions), same(publishPause));
		verify(record).onPartitionsAssigned(same(consumer), same(partitions), same(publishPause));
	}

	@Test
	void partitionsAssignedDuringBatchRetryShouldBePaused() {
		TopicPartition assignedDuringRetry = new TopicPartition("topic", 1);
		CommonMixedErrorHandler mixed = new CommonMixedErrorHandler(new DefaultErrorHandler(),
				new DefaultErrorHandler(new FixedBackOff(0, 1)));
		Consumer<?, ?> consumer = mock();
		given(consumer.assignment()).willReturn(Set.of(TP));
		AtomicBoolean pausedEventPublished = new AtomicBoolean();
		willAnswer(invocation -> {
			// a rebalance completes during the retry poll and assigns another partition
			given(consumer.assignment()).willReturn(Set.of(TP, assignedDuringRetry));
			mixed.onPartitionsAssigned(consumer, List.of(assignedDuringRetry), () -> pausedEventPublished.set(true));
			return ConsumerRecords.empty();
		}).willReturn(ConsumerRecords.empty()).given(consumer).poll(any());
		MessageListenerContainer container = mock();
		given(container.isRunning()).willReturn(true);

		mixed.handleBatch(new RuntimeException("failure"), threeRecords(), consumer, container, () -> { });

		verify(consumer).pause(Set.of(TP, assignedDuringRetry));
		assertThat(pausedEventPublished).isTrue();
	}

	private static DefaultErrorHandler noSeekErrorHandler() {
		DefaultErrorHandler handler = new DefaultErrorHandler((record, exception) -> {
			throw new AssertionError("Unexpected recovery");
		}, new FixedBackOff(0, 9));
		handler.setSeekAfterError(false);
		return handler;
	}

	private static ConsumerRecords<String, String> threeRecords() {
		return new ConsumerRecords<>(Map.of(TP, List.of(
				new ConsumerRecord<>("topic", 0, 0L, "k0", "v0"),
				new ConsumerRecord<>("topic", 0, 1L, "k1", "v1"),
				new ConsumerRecord<>("topic", 0, 2L, "k2", "v2"))), Map.of());
	}

}
