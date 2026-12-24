/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;

import org.springframework.kafka.KafkaException;
import org.springframework.kafka.KafkaException.Level;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.util.backoff.BackOff;

/**
 * Subclass of {@link FailedRecordProcessor} that can process (and recover) a batch. If
 * the listener throws a {@link BatchListenerFailedException}, the offsets prior to the
 * failed record are committed and the remaining records (starting from the failed one)
 * are re-sought for redelivery. When retries are exhausted, the failed record is sent to
 * the recoverer instead of being included in the seeks. Any other exception type is
 * delegated to the fallback handler.
 *
 * <p><strong>Note:</strong> committing offsets for preceding records assumes those records
 * were fully and irreversibly processed before the exception was thrown. Batch listeners
 * that process records in parallel, use multi-step pipelines, or run inside a transaction
 * should throw a plain {@link RuntimeException} instead of {@link BatchListenerFailedException}
 * if they cannot guarantee that; doing so causes the full batch to be redelivered rather
 * than silently skipping records whose side effects may not have completed.
 *
 * @author Gary Russell
 * @author Francois Rosiere
 * @author Wang Zhiyang
 * @author Artem Bilan
 * @author Leos Bitto
 * @author Aditya Pal
 * @author João Guilherme Andrade Santos Jacinto
 *
 * @since 2.8
 *
 * @see BatchListenerFailedException
 */
public abstract class FailedBatchProcessor extends FailedRecordProcessor {

	private static final LoggingCommitCallback LOGGING_COMMIT_CALLBACK = new LoggingCommitCallback();

	private final CommonErrorHandler fallbackBatchHandler;

	/**
	 * Construct an instance with the provided properties.
	 * @param recoverer the recoverer.
	 * @param backOff the back off.
	 * @param fallbackHandler the fallback handler.
	 */
	public FailedBatchProcessor(@Nullable BiConsumer<ConsumerRecord<?, ?>, Exception> recoverer, BackOff backOff,
			CommonErrorHandler fallbackHandler) {

		this(recoverer, backOff, null, fallbackHandler);
	}

	/**
	 * Construct an instance with the provided properties.
	 * @param recoverer the recoverer.
	 * @param backOff the back off.
	 * @param backOffHandler the {@link BackOffHandler}
	 * @param fallbackHandler the fallback handler.
	 * @since 2.9
	 */
	@SuppressWarnings("this-escape") // getFailureTracker() returns an already initialized final field
	public FailedBatchProcessor(@Nullable BiConsumer<ConsumerRecord<?, ?>, Exception> recoverer, BackOff backOff,
			@Nullable BackOffHandler backOffHandler, CommonErrorHandler fallbackHandler) {

		super(recoverer, backOff, backOffHandler);
		this.fallbackBatchHandler = fallbackHandler;
		if (this.fallbackBatchHandler instanceof FallbackBatchErrorHandler handler) {
			handler.setFailureTracker(getFailureTracker());
		}
	}

	@Override
	public void setRetryListeners(RetryListener... listeners) {
		super.setRetryListeners(listeners);
		if (this.fallbackBatchHandler instanceof FallbackBatchErrorHandler handler) {
			handler.setRetryListeners(listeners);
		}
	}

	@Override
	public void setLogLevel(Level logLevel) {
		super.setLogLevel(logLevel);
		if (this.fallbackBatchHandler instanceof KafkaExceptionLogLevelAware handler) {
			handler.setLogLevel(logLevel);
		}
	}

	/**
	 * Set to {@code false} to not reclassify the exception if different from the previous
	 * failure. Default true. If the changed exception is classified as retryable, the existing
	 * back off sequence is used if resetStateOnExceptionChange is false; a new sequence is started
	 * if resetStateOnExceptionChange is true. Only applies when the fallback batch error handler
	 * (for exceptions other than {@link BatchListenerFailedException}) is the default.
	 * @param reclassifyOnExceptionChange false to not reclassify.
	 * @since 2.9.7
	 */
	public void setReclassifyOnExceptionChange(boolean reclassifyOnExceptionChange) {
		if (this.fallbackBatchHandler instanceof FallbackBatchErrorHandler handler) {
			handler.setReclassifyOnExceptionChange(reclassifyOnExceptionChange);
		}
	}

	@Override
	public void setResetStateOnExceptionChange(boolean resetStateOnExceptionChange) {
		super.setResetStateOnExceptionChange(resetStateOnExceptionChange);
		if (this.fallbackBatchHandler instanceof FallbackBatchErrorHandler handler) {
			handler.setResetStateOnExceptionChange(resetStateOnExceptionChange);
		}
	}

	@Override
	protected void notRetryable(Stream<Class<? extends Exception>> notRetryable) {
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			notRetryable.forEach(handler::addNotRetryableExceptions);
		}
	}

	@Override
	void retryable(Stream<Class<? extends Exception>> retryable) {
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			retryable.forEach(handler::addRetryableExceptions);
		}
	}

	@Override
	public void defaultFalse() {
		super.defaultFalse();
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			handler.defaultFalse();
		}
	}

	@Override
	public void defaultFalse(boolean retainStandardFatal) {
		super.defaultFalse(retainStandardFatal);
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			handler.defaultFalse(retainStandardFatal);
		}
	}

	@Override
	public void setClassifications(Map<Class<? extends Throwable>, Boolean> classifications, boolean defaultValue) {
		super.setClassifications(classifications, defaultValue);
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			handler.setClassifications(classifications, defaultValue);
		}
	}

	@Override
	@Nullable
	public Boolean removeClassification(Class<? extends Exception> exceptionType) {
		Boolean removed = super.removeClassification(exceptionType);
		if (this.fallbackBatchHandler instanceof ExceptionClassifier handler) {
			handler.removeClassification(exceptionType);
		}
		return removed;
	}

	/**
	 * Return the fallback batch error handler.
	 * @return the handler.
	 * @since 2.8.8
	 */
	protected CommonErrorHandler getFallbackBatchHandler() {
		return this.fallbackBatchHandler;
	}

	/**
	 * Handle the exception when the remaining records cannot be returned to the caller.
	 * They are always sought, regardless of {@link #isSeekAfterError()}, because they
	 * would otherwise be lost.
	 * @param thrownException the exception.
	 * @param data the consumer records.
	 * @param consumer the consumer.
	 * @param container the container.
	 * @param invokeListener a callback to re-invoke the listener.
	 */
	protected void doHandle(Exception thrownException, ConsumerRecords<?, ?> data, Consumer<?, ?> consumer,
			MessageListenerContainer container, Runnable invokeListener) {

		handle(thrownException, data, consumer, container, invokeListener, true);
	}

	protected <K, V> ConsumerRecords<K, V> handle(Exception thrownException, ConsumerRecords<?, ?> data,
			Consumer<?, ?> consumer, MessageListenerContainer container, Runnable invokeListener) {

		return handle(thrownException, data, consumer, container, invokeListener, isSeekAfterError());
	}

	private <K, V> ConsumerRecords<K, V> handle(Exception thrownException, ConsumerRecords<?, ?> data,
			Consumer<?, ?> consumer, MessageListenerContainer container, Runnable invokeListener,
			boolean seekRemaining) {

		BatchListenerFailedException batchListenerFailedException = getBatchListenerFailedException(thrownException);
		if (batchListenerFailedException == null) {
			this.logger.debug(thrownException, "Expected a BatchListenerFailedException; re-delivering full batch");
			fallback(thrownException, data, consumer, container, invokeListener);
		}
		else {
			getRetryListeners().forEach(listener -> listener.failedDelivery(data, thrownException, 1));
			ConsumerRecord<?, ?> record = batchListenerFailedException.getRecord();
			int index = findFailedIndex(thrownException, data, batchListenerFailedException);
			if (index < 0 || index >= data.count()) {
				this.logger.warn(batchListenerFailedException, () -> {
					if (record != null) {
						return String.format("Record not found in batch: %s-%d@%d; re-seeking batch",
								record.topic(), record.partition(), record.offset());
					}
					else {
						return String.format("Record not found in batch, index %d out of bounds (0, %d); "
								+ "re-seeking batch", index, data.count() - 1);
					}
				});
				fallback(thrownException, data, consumer, container, invokeListener);
			}
			else {
				return seekOrRecover(thrownException, data, consumer, container, index, seekRemaining);
			}
		}
		return ConsumerRecords.empty();
	}

	private void fallback(Exception thrownException, ConsumerRecords<?, ?> data, Consumer<?, ?> consumer,
			MessageListenerContainer container, Runnable invokeListener) {

		this.fallbackBatchHandler.handleBatch(thrownException, data, consumer, container, invokeListener);
	}

	private int findFailedIndex(Exception thrownException, ConsumerRecords<?, ?> polled,
			BatchListenerFailedException failed) {

		var record = failed.getRecord();
		if (record != null) {
			return findIndex(polled, record);
		}
		if (thrownException instanceof ListenerExecutionFailedException listenerFailure) {
			var context = listenerFailure.getBatchFailureContext();
			if (context != null) {
				return findIndex(polled, context.record());
			}
		}
		return failed.getIndex();
	}

	private int findIndex(ConsumerRecords<?, ?> data, @Nullable ConsumerRecord<?, ?> record) {
		if (record == null) {
			return -1;
		}
		int i = 0;
		for (ConsumerRecord<?, ?> datum : data) {
			if (datum.topic().equals(record.topic()) && datum.partition() == record.partition()
					&& datum.offset() == record.offset()) {
				break;
			}
			i++;
		}
		return i;
	}

	@SuppressWarnings("unchecked")
	private <K, V> ConsumerRecords<K, V> seekOrRecover(Exception thrownException, @Nullable ConsumerRecords<?, ?> data,
			Consumer<?, ?> consumer, MessageListenerContainer container, int indexArg, boolean seekRemaining) {

		if (data == null) {
			return ConsumerRecords.empty();
		}
		List<ConsumerRecord<?, ?>> remaining = new ArrayList<>();
		int index = indexArg;
		Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
		for (ConsumerRecord<?, ?> datum : data) {
			if (index-- > 0) {
				offsets.compute(new TopicPartition(datum.topic(), datum.partition()),
						(key, val) -> ListenerUtils.createOffsetAndMetadata(container, datum.offset() + 1,
								datum.leaderEpoch()));
			}
			else {
				remaining.add(datum);
			}
		}

		try {
			if (!offsets.isEmpty()) {
				commit(consumer, container, offsets);
			}
		}
		catch (Exception ex) {
			// Ignore and follow with seek below
		}

		if (seekRemaining) {
			if (!remaining.isEmpty()) {
				SeekUtils.seekOrRecover(thrownException, remaining, consumer, container, false,
						getFailureTracker(), this.logger, getLogLevel());
				ConsumerRecord<?, ?> recovered = remaining.get(0);
				commit(consumer, container,
						Collections.singletonMap(new TopicPartition(recovered.topic(), recovered.partition()),
								ListenerUtils.createOffsetAndMetadata(container, recovered.offset() + 1,
										recovered.leaderEpoch())));
				if (remaining.size() > 1) {
					throw new KafkaException("Seek to current after exception", getLogLevel(), thrownException);
				}
			}
			return ConsumerRecords.empty();
		}
		else {
			if (!remaining.isEmpty()) {
				try {
					if (getFailureTracker().recovered(remaining.get(0), thrownException, container,
							consumer)) {
						remaining.remove(0);
					}
				}
				catch (Exception e) {
					if (SeekUtils.isBackoffException(thrownException)) {
						this.logger.debug(e, () -> KafkaUtils.format(remaining.get(0))
								+ " included in remaining due to retry back off " + thrownException);
					}
					else {
						this.logger.error(e, KafkaUtils.format(remaining.get(0))
								+ " included in remaining due to " + thrownException);
					}
				}
			}
			if (remaining.isEmpty()) {
				return ConsumerRecords.empty();
			}
			Map<TopicPartition, List<ConsumerRecord<K, V>>> remains = new HashMap<>();
			remaining.forEach(rec -> remains.computeIfAbsent(new TopicPartition(rec.topic(), rec.partition()),
					tp -> new ArrayList<>()).add((ConsumerRecord<K, V>) rec));
			return new ConsumerRecords<>(remains, Map.of());
		}
	}

	private static void commit(Consumer<?, ?> consumer, MessageListenerContainer container,
			Map<TopicPartition, OffsetAndMetadata> offsets) {

		ContainerProperties properties = container.getContainerProperties();
		if (properties.isSyncCommits()) {
			consumer.commitSync(offsets, properties.getSyncCommitTimeout());
		}
		else {
			OffsetCommitCallback commitCallback = properties.getCommitCallback();
			if (commitCallback == null) {
				commitCallback = LOGGING_COMMIT_CALLBACK;
			}
			consumer.commitAsync(offsets, commitCallback);
		}
	}

	@Nullable
	static BatchListenerFailedException getBatchListenerFailedException(@Nullable Throwable throwableArg) {
		if (throwableArg == null || throwableArg instanceof BatchListenerFailedException) {
			return (BatchListenerFailedException) throwableArg;
		}

		BatchListenerFailedException target = null;

		Throwable throwable = throwableArg;
		Set<Throwable> checked = new HashSet<>();
		while (throwable.getCause() != null && !checked.contains(throwable.getCause())) {
			throwable = throwable.getCause();
			checked.add(throwable);

			if (throwable instanceof BatchListenerFailedException batchListenerFailedException) {
				target = batchListenerFailedException;
				break;
			}
		}

		return target;
	}

}
