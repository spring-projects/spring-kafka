/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.Nullable;

import org.springframework.kafka.KafkaException;

/**
 * The listener specific {@link KafkaException} extension.
 *
 * @author Gary Russell
 */
@SuppressWarnings("serial")
public class ListenerExecutionFailedException extends KafkaException {

	private final @Nullable String groupId;

	private final transient @Nullable BatchFailureContext batchFailureContext;

	/**
	 * Construct an instance with the provided properties.
	 * @param message the exception message.
	 */
	public ListenerExecutionFailedException(String message) {
		this(message, null, null);
	}

	/**
	 * Construct an instance with the provided properties.
	 * @param message the exception message.
	 * @param cause the cause.
	 */
	public ListenerExecutionFailedException(String message, @Nullable Throwable cause) {
		this(message, null, cause);
	}

	/**
	 * Construct an instance with the provided properties.
	 * @param message the exception message.
	 * @param groupId the container's group.id property.
	 * @param cause the cause.
	 * @since 2.2.4
	 */
	public ListenerExecutionFailedException(String message, @Nullable String groupId, @Nullable Throwable cause) {
		this(message, groupId, cause, null);
	}

	ListenerExecutionFailedException(String message, @Nullable String groupId, @Nullable Throwable cause,
			@Nullable BatchFailureContext batchFailureContext) {

		super(message, cause);
		this.groupId = groupId;
		this.batchFailureContext = batchFailureContext;
	}

	/**
	 * Return the consumer group.id property of the container that threw this exception.
	 * @return the group id; may be null, but not when the exception is passed to an error
	 * handler by a listener container.
	 * @since 2.2.4
	 */
	@Nullable
	public String getGroupId() {
		return this.groupId;
	}

	@Nullable
	BatchFailureContext getBatchFailureContext() {
		return this.batchFailureContext;
	}

	ListenerExecutionFailedException withBatchFailureContext(BatchFailureContext context) {
		String message = getMessage();
		var failure = new ListenerExecutionFailedException(message == null ? "Listener failed" : message,
				this.groupId, getCause(), context);
		failure.setStackTrace(getStackTrace());
		for (Throwable suppressed : getSuppressed()) {
			failure.addSuppressed(suppressed);
		}
		return failure;
	}

	record BatchFailureContext(@Nullable ConsumerRecord<?, ?> record) {

	}

}
