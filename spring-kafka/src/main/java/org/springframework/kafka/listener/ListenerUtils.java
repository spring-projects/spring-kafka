/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

/**
 * Listener utilities.
 *
 * @author Gary Russell
 * @author Francois Rosiere
 * @author Antonio Tomac
 * @author Wang Zhiyang
 * @author Sanghyeok An
 * @author Dongmin Kim
 * @since 2.0
 *
 */
public final class ListenerUtils {

	private ListenerUtils() {
	}

	private static final int DEFAULT_SLEEP_INTERVAL = 100;

	private static final int SMALL_SLEEP_INTERVAL = 10;

	private static final long SMALL_INTERVAL_THRESHOLD = 500;

	/**
	 * Determine the type of the listener.
	 * @param listener the listener.
	 * @return the {@link ListenerType}.
	 */
	public static ListenerType determineListenerType(Object listener) {
		Assert.notNull(listener, "Listener cannot be null");
		ListenerType listenerType;
		if (listener instanceof AcknowledgingConsumerAwareMessageListener
				|| listener instanceof BatchAcknowledgingConsumerAwareMessageListener) {
			listenerType = ListenerType.ACKNOWLEDGING_CONSUMER_AWARE;
		}
		else if (listener instanceof ConsumerAwareMessageListener
				|| listener instanceof BatchConsumerAwareMessageListener) {
			listenerType = ListenerType.CONSUMER_AWARE;
		}
		else if (listener instanceof AcknowledgingMessageListener
				|| listener instanceof BatchAcknowledgingMessageListener) {
			listenerType = ListenerType.ACKNOWLEDGING;
		}
		else if (listener instanceof GenericMessageListener) {
			listenerType = ListenerType.SIMPLE;
		}
		else {
			throw new IllegalArgumentException("Unsupported listener type: " + listener.getClass().getName());
		}
		return listenerType;
	}

	/**
	 * Sleep according to the {@link BackOff}; when the {@link BackOffExecution} returns
	 * {@link BackOffExecution#STOP} sleep for the previous backOff.
	 * @param backOff the {@link BackOff} to create a new {@link BackOffExecution}.
	 * @param executions a thread local containing the {@link BackOffExecution} for this
	 * thread.
	 * @param lastIntervals a thread local containing the previous {@link BackOff}
	 * interval for this thread.
	 * @param container the container or parent container.
	 * @throws InterruptedException if the thread is interrupted.
	 * @since 3.1
	 */
	public static void unrecoverableBackOff(BackOff backOff, Map<Thread, BackOffExecution> executions,
			Map<Thread, Long> lastIntervals, @Nullable MessageListenerContainer container) throws InterruptedException {

		Thread currentThread = Thread.currentThread();
		Long interval = nextBackOff(backOff, executions);
		if (interval == BackOffExecution.STOP) {
			interval = lastIntervals.get(currentThread);
			if (interval == null) {
				interval = 0L;
			}
		}
		lastIntervals.put(currentThread, interval);
		if (interval > 0) {
			stoppableSleep(container, interval);
		}
	}

	static long nextBackOff(BackOff backOff, Map<Thread, BackOffExecution> executions) {

		Thread currentThread = Thread.currentThread();
		BackOffExecution backOffExecution = executions.get(currentThread);
		if (backOffExecution == null) {
			backOffExecution = backOff.start();
			executions.put(currentThread, backOffExecution);
		}
		return backOffExecution.nextBackOff();
	}

	/**
	 * Sleep for the desired timeout, as long as the container continues to run.
	 * @param container the container.
	 * @param interval the timeout.
	 * @throws InterruptedException if the thread is interrupted.
	 * @since 2.7
	 */
	public static void stoppableSleep(@Nullable MessageListenerContainer container, long interval) throws InterruptedException {
		conditionalSleep(Objects.requireNonNull(container)::isRunning, interval);
	}

	/**
	 * Sleep for the desired timeout, as long as shouldSleepCondition supplies true.
	 * A non-positive interval returns immediately without evaluating the condition.
	 * @param shouldSleepCondition to.
	 * @param interval the timeout.
	 * @throws InterruptedException if the thread is interrupted.
	 * @since 3.0.9
	 */
	public static void conditionalSleep(Supplier<Boolean> shouldSleepCondition, long interval) throws InterruptedException {
		if (interval <= 0) {
			return;
		}
		long timeout = System.currentTimeMillis() + interval;
		long sleepInterval = interval > SMALL_INTERVAL_THRESHOLD ? DEFAULT_SLEEP_INTERVAL : SMALL_SLEEP_INTERVAL;
		do {
			Thread.sleep(sleepInterval);
			if (!shouldSleepCondition.get()) {
				break;
			}
		}
		while (System.currentTimeMillis() < timeout);
	}

	/**
	 * Sleep for the desired timeout, as long as shouldSleepCondition supplies true.
	 * This method requires that the consumer is paused; otherwise, ConsumerRecord may be lost.
	 * Periodically calls {@code Consumer.poll(Duration.ZERO)} to prevent a paused consumer from being rebalanced.
	 * A non-positive interval returns immediately without evaluating the condition or polling the consumer.
	 * @param shouldSleepCondition to.
	 * @param interval the timeout.
	 * @param consumer the kafka consumer to call poll().
	 * @throws InterruptedException if the thread is interrupted.
	 */
	public static void conditionalSleepWithPoll(Supplier<Boolean> shouldSleepCondition,
												long interval,
												Consumer<?, ?> consumer) throws InterruptedException {
		if (interval <= 0) {
			return;
		}
		boolean isFirst = true;
		long timeout = System.currentTimeMillis() + interval;
		long sleepInterval = interval > SMALL_INTERVAL_THRESHOLD ? DEFAULT_SLEEP_INTERVAL : SMALL_SLEEP_INTERVAL;
		do {
			Thread.sleep(sleepInterval);
			if (!shouldSleepCondition.get()) {
				break;
			}

			if (isFirst) {
				isFirst = false;
			}
			else {
				// To prevent consumer group rebalancing during retry backoff.
				consumer.poll(Duration.ZERO);
			}
		}
		while (System.currentTimeMillis() < timeout);
	}

	/**
	 * Create a new {@link  OffsetAndMetadata} using the given container and offset.
	 * @param container a container.
	 * @param offset an offset.
	 * @return an offset and metadata.
	 * @since 2.8.6
	 */
	public static OffsetAndMetadata createOffsetAndMetadata(@Nullable MessageListenerContainer container,
															long offset) {
		Assert.state(container != null, "Container cannot be null");
		final OffsetAndMetadataProvider metadataProvider = container.getContainerProperties()
				.getOffsetAndMetadataProvider();
		if (metadataProvider != null) {
			return metadataProvider.provide(new DefaultListenerMetadata(container), offset);
		}
		return new OffsetAndMetadata(offset);
	}

	static OffsetAndMetadata createOffsetAndMetadata(@Nullable MessageListenerContainer container, long offset,
			Optional<Integer> leaderEpoch) {

		return withLeaderEpoch(createOffsetAndMetadata(container, offset), offset, leaderEpoch);
	}

	static OffsetAndMetadata withLeaderEpoch(OffsetAndMetadata result, long sourceOffset,
			Optional<Integer> leaderEpoch) {

		if (result.offset() != sourceOffset || result.leaderEpoch().isPresent() || leaderEpoch.isEmpty()) {
			return result;
		}
		return new OffsetAndMetadata(result.offset(), leaderEpoch, result.metadata());
	}

	/**
	 * Attach the record that an indexed {@link BatchListenerFailedException} refers to,
	 * when the batch delivered to the listener differs from the poll result.
	 * <p>This method is for framework use, such as by listener adapters that filter the
	 * batch. It is not intended to be called by user code and may change or be removed in
	 * a future minor release.
	 * @param failure the listener failure.
	 * @param deliveredBatch the records delivered to the listener, in delivery order.
	 * @return the failure with the batch record context, when applicable.
	 * @since 4.0.10
	 */
	public static RuntimeException attachBatchFailureContext(RuntimeException failure,
			Iterable<? extends ConsumerRecord<?, ?>> deliveredBatch) {

		var batchFailure = FailedBatchProcessor.getBatchListenerFailedException(failure);
		if (batchFailure == null || batchFailure.getRecord() != null) {
			return failure;
		}
		var listenerFailure = failure instanceof ListenerExecutionFailedException decorated
				? decorated : new ListenerExecutionFailedException("Listener failed", failure);
		if (listenerFailure.getBatchFailureContext() != null) {
			// A filtering adapter closer to the listener has already resolved this index.
			return failure;
		}
		int index = batchFailure.getIndex();
		if (index >= 0) {
			for (ConsumerRecord<?, ?> record : deliveredBatch) {
				if (index-- == 0) {
					return listenerFailure.withBatchFailureContext(
							new ListenerExecutionFailedException.BatchFailureContext(record));
				}
			}
		}
		// The index is invalid for the delivered batch, even if it exists in the poll result.
		return listenerFailure.withBatchFailureContext(new ListenerExecutionFailedException.BatchFailureContext(null));
	}

}
