/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Kanaiya Thacker
 */
class CompositeProducerInterceptorTests {

	private final RecordMetadata metadata = new RecordMetadata(new TopicPartition("topic", 0), 0, 0, 0, 0, 0);

	private final Headers headers = new RecordHeaders().add("id", new byte[] { 1 });

	@Test
	void headersReachDelegatesOnAcknowledgement() {
		HeadersInterceptor first = new HeadersInterceptor();
		HeadersInterceptor second = new HeadersInterceptor();
		IllegalStateException failure = new IllegalStateException("failed");

		new CompositeProducerInterceptor<>(first, second).onAcknowledgement(this.metadata, failure, this.headers);

		assertThat(first.headers).containsExactly(this.headers);
		assertThat(second.headers).containsExactly(this.headers);
		assertThat(first.exceptions).containsExactly(failure);
	}

	@Test
	void acknowledgementWithoutHeadersStillReachesDelegates() {
		PlainInterceptor first = new PlainInterceptor();
		PlainInterceptor second = new PlainInterceptor();

		new CompositeProducerInterceptor<>(first, second).onAcknowledgement(this.metadata, null);

		assertThat(first.acknowledged).containsExactly(this.metadata);
		assertThat(second.acknowledged).containsExactly(this.metadata);
	}

	@Test
	void delegateWithoutHeadersIsCalledOnce() {
		PlainInterceptor delegate = new PlainInterceptor();

		new CompositeProducerInterceptor<>(delegate).onAcknowledgement(this.metadata, null, this.headers);

		assertThat(delegate.acknowledged).containsExactly(this.metadata);
	}

	@Test
	void failingDelegateDoesNotStopTheNextOneWithHeaders() {
		HeadersInterceptor failing = new HeadersInterceptor() {

			@Override
			public void onAcknowledgement(RecordMetadata metadata, Exception exception, Headers headers) {
				throw new IllegalStateException("expected");
			}

		};
		HeadersInterceptor next = new HeadersInterceptor();

		new CompositeProducerInterceptor<>(failing, next).onAcknowledgement(this.metadata, null, this.headers);

		assertThat(next.headers).containsExactly(this.headers);
	}

	private static class PlainInterceptor implements ProducerInterceptor<String, String> {

		final List<RecordMetadata> acknowledged = new ArrayList<>();

		@Override
		public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
			return record;
		}

		@Override
		public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
			this.acknowledged.add(metadata);
		}

		@Override
		public void close() {
		}

		@Override
		public void configure(Map<String, ?> configs) {
		}

	}

	private static class HeadersInterceptor extends PlainInterceptor {

		final List<Headers> headers = new ArrayList<>();

		final List<Exception> exceptions = new ArrayList<>();

		@Override
		public void onAcknowledgement(RecordMetadata metadata, Exception exception, Headers headers) {
			this.headers.add(headers);
			this.exceptions.add(exception);
		}

	}

}
