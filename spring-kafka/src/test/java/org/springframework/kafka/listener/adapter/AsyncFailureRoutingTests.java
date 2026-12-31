/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener.adapter;

import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class AsyncFailureRoutingTests {

	@Test
	void routesFailuresToTheirConsumerAndRemovesStoppedConsumers() {
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				new RecordMessagingMessageListenerAdapter<>(this, null);
		Consumer<String, String> first = mock();
		Consumer<String, String> second = mock();
		List<String> calls = new ArrayList<>();
		adapter.setCallbackForAsyncFailure((record, ex) -> calls.add("fallback"));
		adapter.addCallbackForAsyncFailure(first, (record, ex) -> calls.add("first"));
		adapter.addCallbackForAsyncFailure(second, (record, ex) -> calls.add("second"));
		ConsumerRecord<String, String> record = new ConsumerRecord<>("topic", 0, 0L, "key", "value");
		GenericMessage<String> message = new GenericMessage<>("value");
		RuntimeException failure = new IllegalStateException("failed");

		adapter.asyncFailure(record, null, first, failure, message);
		adapter.asyncFailure(record, null, second, failure, message);
		adapter.removeCallbackForAsyncFailure(first);
		adapter.asyncFailure(record, null, first, failure, message);
		adapter.asyncFailure(record, null, second, failure, message);

		assertThat(calls).containsExactly("first", "second", "fallback", "second");
	}

}
