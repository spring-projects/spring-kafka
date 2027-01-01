/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.jspecify.annotations.Nullable;

import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryOperations;
import org.springframework.core.retry.Retryable;
import org.springframework.util.Assert;

/**
 * A deserializer configured with a delegate and a {@link RetryOperations} to retry
 * deserialization in case of transient errors.
 *
 * @param <T> Type to be deserialized into.
 *
 * @author Gary Russell
 * @author Wang Zhiyang
 * @author Soby Chacko
 * @author Stephane Nicoll
 * @author Ngoc Nhan
 * @author Hyunseung LIM
 *
 * @since 2.3
 */
public class RetryingDeserializer<T> implements Deserializer<T> {

	private final Deserializer<T> delegate;

	private final RetryOperations retryOperations;

	private @Nullable Function<RetryException, T> recoveryCallback;

	public RetryingDeserializer(Deserializer<T> delegate, RetryOperations retryOperations) {
		Assert.notNull(delegate, "the 'delegate' deserializer cannot be null");
		Assert.notNull(retryOperations, "the 'retryOperations' deserializer cannot be null");
		this.delegate = delegate;
		this.retryOperations = retryOperations;
	}

	/**
	 * Set a recovery callback to execute when the retries are exhausted.
	 * @param recoveryCallback the recovery callback
	 * @since 4.0
	 * @see RetryException
	 */
	public void setRecoveryCallback(Function<RetryException, T> recoveryCallback) {
		this.recoveryCallback = recoveryCallback;
	}

	@Override
	public void configure(Map<String, ?> configs, boolean isKey) {
		this.delegate.configure(configs, isKey);
	}

	@Override
	public @Nullable T deserialize(String topic, byte @Nullable [] data) {
		return execute(() -> this.delegate.deserialize(topic, data));
	}

	@Override
	public @Nullable T deserialize(String topic, Headers headers, byte @Nullable [] data) {
		return execute(headers, () -> this.delegate.deserialize(topic, headers, data));
	}

	@Override
	public @Nullable T deserialize(String topic, Headers headers, @Nullable ByteBuffer data) {
		return execute(headers, () -> this.delegate.deserialize(topic, headers,
				data == null ? null : data.duplicate().order(data.order())));
	}

	@Override
	public void close() {
		this.delegate.close();
	}

	private @Nullable T execute(Headers headers, Retryable<@Nullable T> retryable) {
		if (headers == null) {
			return execute(retryable);
		}
		Header[] original = headers.toArray();
		return execute(new Retryable<>() {

			private boolean retry;

			@Override
			public @Nullable T execute() throws Throwable {
				if (this.retry) {
					restoreHeaders(headers, original);
				}
				this.retry = true;
				return retryable.execute();
			}

		});
	}

	private static void restoreHeaders(Headers headers, Header[] original) {
		Header[] current = headers.toArray();
		if (Arrays.equals(current, original)) {
			return;
		}
		for (Header header : current) {
			headers.remove(header.key());
		}
		for (Header header : original) {
			headers.add(header);
		}
	}

	private @Nullable T execute(Retryable<@Nullable T> retryable) {
		try {
			return this.retryOperations.execute(retryable);
		}
		catch (RetryException ex) {
			if (this.recoveryCallback != null) {
				return this.recoveryCallback.apply(ex);
			}
			Throwable cause = ex.getCause();
			if (cause instanceof RuntimeException runtimeEx) {
				throw runtimeEx;
			}
			throw new IllegalStateException(cause);
		}
	}

}
