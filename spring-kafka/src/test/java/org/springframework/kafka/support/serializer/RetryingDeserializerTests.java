/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.function.Function;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;

import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Wang Zhiyang
 * @author Soby Chacko
 * @author Hyunseung LIM
 * @since 2.3
 */
class RetryingDeserializerTests {

	@Test
	void basicRetryingDeserializer() {
		Deser delegate = new Deser();
		RetryingDeserializer<String> rdes = new RetryingDeserializer<>(delegate, new RetryTemplate());
		assertThat(rdes.deserialize("foo", "bar".getBytes())).isEqualTo("bar");
		assertThat(delegate.n).isEqualTo(3);
		delegate.n = 0;
		assertThat(rdes.deserialize("foo", new RecordHeaders(), "bar".getBytes())).isEqualTo("bar");
		assertThat(delegate.n).isEqualTo(3);
		delegate.n = 0;
		ByteBuffer byteBuffer = StandardCharsets.UTF_8.encode("byteBuffer");
		assertThat(rdes.deserialize("foo", new RecordHeaders(), byteBuffer)).isEqualTo("byteBuffer");
		rdes.close();
	}

	@Test
	void retryUsesTheDeclaredJsonTypeAfterReadFailure() {
		Headers headers = new RecordHeaders();
		headers.add("__TypeId__", Integer.class.getName().getBytes(StandardCharsets.UTF_8));
		// Without the type header, the retry would read this value as a Long.
		byte[] data = "2147483648".getBytes(StandardCharsets.UTF_8);
		RetryPolicy policy = RetryPolicy.builder().maxRetries(1).delay(Duration.ZERO).build();
		JacksonJsonDeserializer<Object> reader = spy(new JacksonJsonDeserializer<>(Object.class));
		try (RetryingDeserializer<Object> retry = new RetryingDeserializer<>(reader, new RetryTemplate(policy))) {
			assertThatExceptionOfType(SerializationException.class)
					.isThrownBy(() -> retry.deserialize("topic", headers, data));
			verify(reader, times(2)).deserialize("topic", headers, data);
			assertThat(headers.lastHeader("__TypeId__")).isNull();
		}
	}

	@Test
	void restoresHeadersOnlyBeforeEachByteBufferRetry() {
		Headers headers = new RecordHeaders();
		headers.add("trace", new byte[] { 1 }).add("type", null).add("trace", new byte[] { 2 });
		Header[] original = headers.toArray();
		Deserializer<String> delegate = new Deser() {

			@Override
			public String deserialize(String topic, Headers attempt, ByteBuffer data) {
				assertThat(attempt.toArray()).containsExactly(original);
				attempt.remove("trace");
				if (this.n++ < 2) {
					attempt.add("temporary", null);
					throw new IllegalStateException("Transient failure");
				}
				return "ok";
			}

		};
		RetryPolicy policy = RetryPolicy.builder().maxRetries(2).delay(Duration.ZERO).build();
		try (RetryingDeserializer<String> retry = new RetryingDeserializer<>(delegate, new RetryTemplate(policy))) {
			assertThat(retry.deserialize("topic", headers, ByteBuffer.allocate(1))).isEqualTo("ok");
			assertThat(headers.toArray()).containsExactly(original[1]);
		}
	}

	@Test
	void retryPreservesByteBufferRangeAndOrder() {
		ByteBuffer input = StandardCharsets.UTF_8.encode("x123y").order(ByteOrder.LITTLE_ENDIAN);
		input.position(1).limit(4);
		Deserializer<String> delegate = new Deser() {

			@Override
			public String deserialize(String topic, Headers headers, ByteBuffer data) {
				assertThat(data.position()).isEqualTo(1);
				assertThat(data.limit()).isEqualTo(4);
				assertThat(data.order()).isEqualTo(ByteOrder.LITTLE_ENDIAN);
				if (this.n++ == 0) {
					data.get();
					data.limit(3);
					throw new IllegalStateException("Transient failure after reading one byte");
				}
				return StandardCharsets.UTF_8.decode(data).toString();
			}

		};
		RetryPolicy policy = RetryPolicy.builder().maxRetries(1).delay(Duration.ZERO).build();
		try (var deserializer = new RetryingDeserializer<>(delegate, new RetryTemplate(policy))) {
			assertThat(deserializer.deserialize("foo", new RecordHeaders(), input)).isEqualTo("123");
		}
	}

	@Test
	void passesNullByteBufferToDelegate() {
		Deserializer<String> delegate = mock();
		RecordHeaders headers = new RecordHeaders();
		try (var deserializer = new RetryingDeserializer<>(delegate, new RetryTemplate())) {
			assertThat(deserializer.deserialize("foo", headers, (ByteBuffer) null)).isNull();
			verify(delegate).deserialize("foo", headers, (ByteBuffer) null);
		}
	}

	@Test
	void retryingDeserializerWithRecoveryCallback() throws Exception {
		RetryingDeserializer<String> rdes = new RetryingDeserializer<>((s, b) -> {
			throw new RuntimeException();
		}, new RetryTemplate());
		Function<RetryException, String> recoveryCallback = mock();
		rdes.setRecoveryCallback(recoveryCallback);
		rdes.deserialize("my-topic", "my-data".getBytes());
		verify(recoveryCallback).apply(any(RetryException.class));
	}

	public static class Deser implements Deserializer<String> {

		int n;

		@Override
		public void configure(Map<String, ?> configs, boolean isKey) {
		}

		@Override
		public String deserialize(String topic, byte[] data) {
			if (n++ < 2) {
				throw new RuntimeException();
			}
			return new String(data);
		}

		@Override
		public String deserialize(String topic, Headers headers, byte[] data) {
			if (n++ < 2) {
				throw new RuntimeException();
			}
			return new String(data);
		}

		@Override
		public String deserialize(String topic, Headers headers, ByteBuffer data) {
			if (n++ < 1) {
				throw new RuntimeException();
			}
			return new String(Utils.toArray(data));
		}

		@Override
		public void close() {
			// empty
		}

	}

}
