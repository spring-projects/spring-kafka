/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.transaction.KafkaAwareTransactionManager;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.Mockito.mock;

/**
 * Tests for bounded cross-poll acknowledgments.
 *
 * @author 김 재욱
 */
class AsyncAckWindowConfigurationTests {

	@Test
	void rejectListenersThatCannotAcknowledgeRecords() {
		var container = container();
		container.getContainerProperties().setMessageListener((MessageListener<String, String>) record -> { });
		assertThatIllegalStateException().isThrownBy(container::start)
				.withMessageContaining("acknowledging record listener");
	}

	@Test
	void requireExplicitManualRecordAcknowledgmentsAndSynchronousCommits() {
		List<Consumer<ContainerProperties>> invalid = List.of(
				p -> p.setAsyncAcks(false),
				p -> p.setAckMode(ContainerProperties.AckMode.BATCH),
				p -> p.setSyncCommits(false),
				p -> p.setFixTxOffsets(true),
				p -> p.setKafkaAwareTransactionManager(mock(KafkaAwareTransactionManager.class)),
				p -> p.setMessageListener((BatchMessageListener<String, String>) records -> { }));
		for (var change : invalid) {
			var container = container();
			change.accept(container.getContainerProperties());
			assertThatIllegalStateException().isThrownBy(container::start).withMessageContaining("asyncAcksMaxInFlight");
		}
	}

	@Test
	void rejectSeekingErrorHandlerAndImpossibleLimit() {
		var handler = container();
		handler.setCommonErrorHandler(new DefaultErrorHandler());
		assertThatIllegalStateException().isThrownBy(handler::start).withMessageContaining("CommonContainerStopping");
		var limit = container();
		limit.getContainerProperties().setAsyncAcksMaxInFlight(1);
		assertThatIllegalStateException().isThrownBy(limit::start).withMessageContaining("max.poll.records");
		assertThatIllegalArgumentException().isThrownBy(() -> limit.getContainerProperties().setAsyncAcksMaxInFlight(-1));
	}

	private KafkaMessageListenerContainer<String, String> container() {
		var properties = new ContainerProperties("test");
		properties.setGroupId("test");
		properties.setAsyncAcks(true);
		properties.setAckMode(ContainerProperties.AckMode.MANUAL);
		properties.setAsyncAcksMaxInFlight(2);
		properties.setMessageListener((AcknowledgingMessageListener<String, String>) (record, ack) -> { });
		var factory = new DefaultKafkaConsumerFactory<String, String>(Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 2));
		var container = new KafkaMessageListenerContainer<>(factory, properties);
		container.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
		return container;
	}

}
