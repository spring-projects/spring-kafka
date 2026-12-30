/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.core.log.LogAccessor;
import org.springframework.data.util.DirectFieldAccessFallbackBeanWrapper;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Francois Rosiere
 * @author Soby Chacko
 * @author Mansur Akhmadi
 * @since 3.0.3
 *
 */
public class FailedBatchProcessorTests {

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void indexOutOfBounds() {
		CommonErrorHandler mockEH = mock(CommonErrorHandler.class);
		willThrow(new IllegalStateException("fallback")).given(mockEH).handleBatch(any(), any(), any(), any(), any());

		TestFBP testFBP = new TestFBP((rec, ex) -> { }, new FixedBackOff(0L, 0L), mockEH);
		LogAccessor logger = spy(new LogAccessor(LogFactory.getLog("test")));
		new DirectFieldAccessFallbackBeanWrapper(testFBP).setPropertyValue("logger", logger);


		ConsumerRecords records = new ConsumerRecords(Map.of(new TopicPartition("topic", 0),
				List.of(mock(ConsumerRecord.class), mock(ConsumerRecord.class))), Map.of());
		assertThatIllegalStateException().isThrownBy(() -> testFBP.handle(new BatchListenerFailedException("test", 3),
					records, mock(Consumer.class), mock(MessageListenerContainer.class), mock(Runnable.class)))
				.withMessage("fallback");
		ArgumentCaptor<Supplier<String>> captor = ArgumentCaptor.forClass(Supplier.class);
		verify(logger).warn(any(BatchListenerFailedException.class), captor.capture());
		String output = captor.getValue().get();
		assertThat(output).contains("Record not found in batch, index 3 out of bounds (0, 1);");
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void recordNotPresent() {
		CommonErrorHandler mockEH = mock(CommonErrorHandler.class);
		willThrow(new IllegalStateException("fallback")).given(mockEH).handleBatch(any(), any(), any(), any(), any());

		TestFBP testFBP = new TestFBP((rec, ex) -> { }, new FixedBackOff(0L, 0L), mockEH);
		LogAccessor logger = spy(new LogAccessor(LogFactory.getLog("test")));
		new DirectFieldAccessFallbackBeanWrapper(testFBP).setPropertyValue("logger", logger);


		ConsumerRecord rec1 = new ConsumerRecord("topic", 0, 0L, null, null);
		ConsumerRecord rec2 = new ConsumerRecord("topic", 0, 1L, null, null);
		ConsumerRecords records = new ConsumerRecords(Map.of(new TopicPartition("topic", 0), List.of(rec1, rec2)),
				Map.of());
		ConsumerRecord unknownRecord = new ConsumerRecord("topic", 42, 123L, null, null);
		assertThatIllegalStateException().isThrownBy(() ->
					testFBP.handle(new BatchListenerFailedException("topic", unknownRecord),
							records, mock(Consumer.class), mock(MessageListenerContainer.class), mock(Runnable.class)))
				.withMessage("fallback");
		ArgumentCaptor<Supplier<String>> captor = ArgumentCaptor.forClass(Supplier.class);
		verify(logger).warn(any(BatchListenerFailedException.class), captor.capture());
		String output = captor.getValue().get();
		assertThat(output).contains("Record not found in batch: topic-42@123;");
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void testExceptionDuringCommit() {
		CommonErrorHandler mockEH = mock(CommonErrorHandler.class);
		willThrow(new IllegalStateException("ise")).given(mockEH).handleBatch(any(), any(), any(), any(), any());

		ConsumerRecord rec1 = new ConsumerRecord("topic", 0, 0L, null, null);
		ConsumerRecord rec2 = new ConsumerRecord("topic", 0, 1L, null, null);
		ConsumerRecord rec3 = new ConsumerRecord("topic", 0, 2L, null, null);

		ConsumerRecords records = new ConsumerRecords(Map.of(new TopicPartition("topic", 0), List.of(rec1, rec2, rec3)),
				Map.of());
		TestFBP testFBP = new TestFBP((rec, ex) -> { }, new FixedBackOff(2L, 2L), mockEH);
		final Consumer consumer = mock(Consumer.class);
		willThrow(new RebalanceInProgressException("rebalance in progress")).given(consumer).commitSync(anyMap(), any());
		final MessageListenerContainer mockMLC = mock(MessageListenerContainer.class);
		willReturn(new ContainerProperties("topic")).given(mockMLC).getContainerProperties();
		assertThatExceptionOfType(RecordInRetryException.class).isThrownBy(() ->
				testFBP.handle(new BatchListenerFailedException("topic", rec2),
						records, consumer, mockMLC, mock(Runnable.class))
		).withMessage("Record in retry and not yet recovered");
	}

	/*
	 * The container commits the records that precede the first remaining record, so the
	 * remaining records must be in the same order as in the original batch.
	 */
	@Test
	void unprocessedRecordsAreNotCommittedWithoutSeeks() throws InterruptedException {
		Map<TopicPartition, List<ConsumerRecord<String, String>>> polled = new LinkedHashMap<>();
		for (int partition = 3; partition >= 0; partition--) {
			polled.put(new TopicPartition("topic", partition),
					List.of(new ConsumerRecord<>("topic", partition, 0L, null, "value" + partition)));
		}
		Consumer<String, String> consumer = mock();
		AtomicBoolean first = new AtomicBoolean(true);
		willAnswer(invocation -> {
			if (first.getAndSet(false)) {
				return new ConsumerRecords<>(polled, Map.of());
			}
			Thread.sleep(10);
			return ConsumerRecords.empty();
		}).given(consumer).poll(any());
		Map<TopicPartition, OffsetAndMetadata> commits = new ConcurrentHashMap<>();
		willAnswer(invocation -> {
			commits.putAll(invocation.getArgument(0));
			return null;
		}).given(consumer).commitSync(anyMap(), any());
		ConsumerFactory<String, String> consumerFactory = mock();
		willReturn(consumer).given(consumerFactory).createConsumer(any(), any(), any(), any());

		List<List<String>> deliveries = new CopyOnWriteArrayList<>();
		Map<TopicPartition, OffsetAndMetadata> commitsBeforeRedelivery = new ConcurrentHashMap<>();
		CountDownLatch redelivered = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("topic");
		containerProperties.setGroupId("group");
		containerProperties.setMessageListener((BatchMessageListener<String, String>) records -> {
			deliveries.add(records.stream().map(ConsumerRecord::value).toList());
			if (deliveries.size() == 1) {
				throw new BatchListenerFailedException("test", 1);
			}
			commitsBeforeRedelivery.putAll(commits);
			redelivered.countDown();
		});
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(0L, 1L));
		errorHandler.setSeekAfterError(false);
		KafkaMessageListenerContainer<String, String> container =
				new KafkaMessageListenerContainer<>(consumerFactory, containerProperties);
		container.setCommonErrorHandler(errorHandler);
		container.start();
		try {
			assertThat(redelivered.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
		}
		assertThat(commitsBeforeRedelivery)
				.containsOnly(Map.entry(new TopicPartition("topic", 3), new OffsetAndMetadata(1L)));
		assertThat(deliveries).containsExactly(
				List.of("value3", "value2", "value1", "value0"),
				List.of("value2", "value1", "value0"));
	}

	static class TestFBP extends FailedBatchProcessor {

		TestFBP(BiConsumer<ConsumerRecord<?, ?>, Exception> recoverer, BackOff backOff,
				CommonErrorHandler fallbackHandler) {

			super(recoverer, backOff, fallbackHandler);
		}

	}
}
