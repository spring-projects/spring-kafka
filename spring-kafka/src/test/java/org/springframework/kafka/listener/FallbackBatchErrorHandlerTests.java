/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;

import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * @author Gary Russell
 * @author WooSeung Kim
 * @since 2.3.7
 *
 */
public class FallbackBatchErrorHandlerTests {

	private int invoked;

	@Test
	void recover() {
		this.invoked = 0;
		List<ConsumerRecord<?, ?>> recovered = new ArrayList<>();
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 3L), (cr, ex) ->  {
			recovered.add(cr);
		});
		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		map.put(new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		eh.handleBatch(new RuntimeException(), records, consumer, container, () -> {
			this.invoked++;
			throw new RuntimeException();
		});
		assertThat(this.invoked).isEqualTo(3);
		assertThat(recovered).hasSize(2);
		verify(consumer).pause(any());
		verify(consumer, times(2 * this.invoked)).poll(any());
		verify(consumer).resume(any());
		verify(consumer, times(2)).assignment();
		verifyNoMoreInteractions(consumer);
	}

	@Test
	void successOnRetry() {
		this.invoked = 0;
		List<ConsumerRecord<?, ?>> recovered = new ArrayList<>();
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 3L), (cr, ex) ->  {
			recovered.add(cr);
		});
		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		map.put(new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		eh.handleBatch(new RuntimeException(), records, consumer, container, () -> this.invoked++);
		assertThat(this.invoked).isEqualTo(1);
		assertThat(recovered).hasSize(0);
		verify(consumer).pause(any());
		verify(consumer, times(2)).poll(any());
		verify(consumer).resume(any());
		verify(consumer, times(2)).assignment();
		verifyNoMoreInteractions(consumer);
	}

	@Test
	void recoveryFails() {
		this.invoked = 0;
		List<ConsumerRecord<?, ?>> recovered = new ArrayList<>();
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 3L), (cr, ex) ->  {
			recovered.add(cr);
			throw new RuntimeException("can't recover");
		});
		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		map.put(new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		assertThatExceptionOfType(RuntimeException.class).isThrownBy(() ->
		eh.handleBatch(new RuntimeException(), records, consumer, container, () -> {
			this.invoked++;
			throw new RuntimeException();
		}));
		assertThat(this.invoked).isEqualTo(3);
		assertThat(recovered).hasSize(1);
		verify(consumer).pause(any());
		verify(consumer, times(2 * this.invoked)).poll(any());
		verify(consumer).resume(any());
		verify(consumer, times(2)).assignment();
		verify(consumer).seek(new TopicPartition("foo", 0), 0L);
		verify(consumer).seek(new TopicPartition("foo", 1), 0L);
	}

	@Test
	void exitOnContainerStop() {
		this.invoked = 0;
		List<ConsumerRecord<?, ?>> recovered = new ArrayList<>();
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0, 99999), (cr, ex) ->  {
			recovered.add(cr);
		});
		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		map.put(new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());
		Consumer<?, ?> consumer = mock(Consumer.class);
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		AtomicBoolean stopped = new AtomicBoolean(true);
		willAnswer(inv -> stopped.get()).given(container).isRunning();
		assertThatExceptionOfType(KafkaException.class).isThrownBy(() ->
			eh.handleBatch(new RuntimeException(), records, consumer, container, () -> {
				this.invoked++;
				stopped.set(false);
				throw new RuntimeException();
			})
		).withMessage("Container stopped during retries");
		assertThat(this.invoked).isEqualTo(1);
	}

	@Test
	void rePauseOnRebalance() {
		this.invoked = 0;
		List<ConsumerRecord<?, ?>> recovered = new ArrayList<>();
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 1L), (cr, ex) ->  {
			recovered.add(cr);
		});
		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		map.put(new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());
		Consumer<?, ?> consumer = mock(Consumer.class);
		given(consumer.assignment()).willReturn(map.keySet());
		AtomicBoolean pubPauseCalled = new AtomicBoolean();
		willAnswer(inv -> {
			eh.onPartitionsAssigned(consumer, List.of(new TopicPartition("foo", 0), new TopicPartition("foo", 1)),
					() -> pubPauseCalled.set(true));
			return records;
		}).given(consumer).poll(any());
		KafkaMessageListenerContainer<?, ?> container = mock(KafkaMessageListenerContainer.class);
		given(container.getContainerFor(any(), anyInt())).willReturn(container);
		given(container.isRunning()).willReturn(true);
		eh.handleBatch(new RuntimeException(), records, consumer, container, () -> {
			this.invoked++;
			throw new RuntimeException();
		});
		assertThat(this.invoked).isEqualTo(1);
		assertThat(recovered).hasSize(2);
		InOrder inOrder = inOrder(consumer, container);
		inOrder.verify(consumer).pause(any());
		inOrder.verify(container).publishConsumerPausedEvent(map.keySet(), "For batch retry");
		inOrder.verify(consumer).poll(any());
		inOrder.verify(consumer).pause(any());
		inOrder.verify(consumer).poll(any());
		inOrder.verify(consumer).pause(any());
		inOrder.verify(consumer).resume(any());
		inOrder.verify(container).publishConsumerResumedEvent(map.keySet());
		verify(consumer, times(4)).assignment();
		verifyNoMoreInteractions(consumer);
		assertThat(pubPauseCalled.get()).isTrue();
	}

	@Test
	void resetRetryingFlagOnExceptionFromRetryBatch() {
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 1L), (consumerRecord, e) -> { });

		Consumer<?, ?> consumer = mock(Consumer.class);
		// KafkaException could be thrown from SeekToCurrentBatchErrorHandler, but it is hard to mock
		KafkaException exception = new KafkaException("Failed consumer.resume()");
		willThrow(exception).given(consumer).resume(any());

		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);

		Map<TopicPartition, List<ConsumerRecord<Object, Object>>> map = new HashMap<>();
		map.put(new TopicPartition("foo", 0),
				Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, "foo", "bar")));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(map, Map.of());

		assertThatThrownBy(() -> eh.handleBatch(new RuntimeException(), records, consumer, container, () -> { }))
				.isSameAs(exception);

		assertThat(getRetryingFieldValue(eh))
				.withFailMessage("retrying field was not reset to false")
				.isFalse();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void reclassifyOnExceptionChange() {
		AtomicReference<Exception> thrown = new AtomicReference<>();
		DefaultErrorHandler eh = new DefaultErrorHandler((cr, ex) ->  {
			thrown.set(ex);
		}, new FixedBackOff(0L, Long.MAX_VALUE));
		eh.addNotRetryableExceptions(IllegalArgumentException.class);
		ConsumerRecords records = new ConsumerRecords(
				Map.of(new TopicPartition("foo", 0),
						List.of(new ConsumerRecord("foo", 0, 0L, null, "bar"))), Map.of());
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		eh.handleBatch(new IllegalStateException(), records, mock(Consumer.class), container,
				() -> {
					throw new ListenerExecutionFailedException("", new IllegalArgumentException());
				});
		assertThat(thrown.get()).isInstanceOf(ListenerExecutionFailedException.class)
				.extracting("cause")
				.isInstanceOf(IllegalArgumentException.class);
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void reclassifyUseSameBackOffOnExceptionChange() {
		AtomicReference<Exception> thrown = new AtomicReference<>();
		DefaultErrorHandler eh = new DefaultErrorHandler((cr, ex) ->  {
			thrown.set(ex);
		}, new FixedBackOff(0L, 3));
		ConsumerRecords records = new ConsumerRecords(
				Map.of(new TopicPartition("foo", 0),
						List.of(new ConsumerRecord("foo", 0, 0L, null, "bar"))), Map.of());
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		AtomicInteger retries = new AtomicInteger();
		eh.handleBatch(new IllegalStateException(), records, mock(Consumer.class), container,
				() -> {
					retries.incrementAndGet();
					throw new ListenerExecutionFailedException("", new IllegalArgumentException());
				});
		assertThat(thrown.get()).isInstanceOf(ListenerExecutionFailedException.class)
				.extracting("cause")
				.isInstanceOf(IllegalArgumentException.class);
		assertThat(retries.get()).isEqualTo(3);
	}

	@Test
	void reclassifyResetBackOffOnExceptionChange() {
		AtomicReference<Exception> thrown = new AtomicReference<>();
		DefaultErrorHandler eh = new DefaultErrorHandler((cr, ex) ->  {
			thrown.set(ex);
		}, new FixedBackOff(0L, 3));
		eh.setResetStateOnExceptionChange(true);
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("foo", 0),
						List.of(new ConsumerRecord<>("foo", 0, 0L, null, "bar"))), Map.of());
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);
		AtomicInteger retries = new AtomicInteger();
		eh.handleBatch(new IllegalStateException(), records, mock(Consumer.class), container,
				() -> {
					retries.incrementAndGet();
					throw new ListenerExecutionFailedException("", new IllegalArgumentException());
				});
		assertThat(thrown.get()).isInstanceOf(ListenerExecutionFailedException.class)
				.extracting("cause")
				.isInstanceOf(IllegalArgumentException.class);
		assertThat(retries.get()).isEqualTo(4);
	}

	@Test
	void usingBackOffFunction() {
		AtomicReference<Exception> thrown = new AtomicReference<>();
		DefaultErrorHandler eh = new DefaultErrorHandler((cr, ex) ->  {
			thrown.set(ex);
		}, new FixedBackOff(0L, 2));
		eh.setBackOffFunction((cr, ex) -> ex instanceof UnsupportedOperationException ?
				new FixedBackOff(0L, 1) : null);
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("foo", 0),
						List.of(new ConsumerRecord<>("foo", 0, 0L, null, "bar"))), Map.of());
		MessageListenerContainer container = mock(MessageListenerContainer.class);
		given(container.isRunning()).willReturn(true);

		// first thrown exception is UnsupportedOperationException, so BackOffFunction should cause 1 retry
		AtomicInteger retries = new AtomicInteger();
		eh.handleBatch(new UnsupportedOperationException(), records, mock(Consumer.class), container,
				() -> {
					retries.incrementAndGet();
					throw new ListenerExecutionFailedException("", new IllegalArgumentException());
				});
		assertThat(thrown.get()).isInstanceOf(ListenerExecutionFailedException.class)
				.extracting("cause")
				.isInstanceOf(IllegalArgumentException.class);
		assertThat(retries.get()).isEqualTo(1);

		// first thrown exception is IllegalArgumentException, so BackOffFunction should return null
		// which means that DefaultErrorHandler should use its the default FixedBackOff with 2 retries
		retries.set(0);
		eh.handleBatch(new IllegalArgumentException(), records, mock(Consumer.class), container,
				() -> {
					retries.incrementAndGet();
					throw new ListenerExecutionFailedException("", new IllegalArgumentException());
				});
		assertThat(thrown.get()).isInstanceOf(ListenerExecutionFailedException.class)
				.extracting("cause")
				.isInstanceOf(IllegalArgumentException.class);
		assertThat(retries.get()).isEqualTo(2);
	}

	@Test
	void recoverWithConsumerToVerifyDeadLetterPartition() {
		KafkaOperations<Object, Object> template = mock();
		given(template.send(ArgumentMatchers.<ProducerRecord<Object, Object>>any())).willReturn(CompletableFuture.completedFuture(null));
		Consumer<?, ?> consumer = mock();
		given(consumer.partitionsFor("orders-dlt", Duration.ofSeconds(5)))
				.willReturn(List.of(new PartitionInfo("orders-dlt", 0, null, null, null)));
		FallbackBatchErrorHandler eh = new FallbackBatchErrorHandler(new FixedBackOff(0L, 0L),
				new DeadLetterPublishingRecoverer(template));
		ConsumerRecords<?, ?> records = new ConsumerRecords<>(Map.of(new TopicPartition("orders", 1),
				List.of(new ConsumerRecord<>("orders", 1, 0L, "key", "value"))), Map.of());
		MessageListenerContainer container = mock();
		given(container.isRunning()).willReturn(true);
		eh.handleBatch(new RuntimeException(), records, consumer, container, () -> { });
		ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.captor();
		verify(template).send(captor.capture());
		assertThat(captor.getValue().topic()).isEqualTo("orders-dlt");
		assertThat(captor.getValue().partition()).isNull();
	}

	private boolean getRetryingFieldValue(FallbackBatchErrorHandler errorHandler) {
		Field field = ReflectionUtils.findField(FallbackBatchErrorHandler.class, "retrying");
		ReflectionUtils.makeAccessible(field);
		@SuppressWarnings("unchecked")
		Map<Thread, Boolean> value = (Map<Thread, Boolean>) ReflectionUtils.getField(field, errorHandler);
		return Boolean.TRUE.equals(value.get(Thread.currentThread()));
	}

}
