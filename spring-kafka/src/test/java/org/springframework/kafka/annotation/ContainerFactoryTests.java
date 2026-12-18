/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.annotation;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import org.springframework.kafka.config.AbstractKafkaListenerEndpoint;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpoint;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter;
import org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter;
import org.springframework.kafka.support.converter.MessageConverter;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * @author Gary Russell
 * @author Soby Chacko
 * @since 2.2
 *
 */
public class ContainerFactoryTests {

	@Test
	void testConfigContainer() {
		ConcurrentKafkaListenerContainerFactory<String, String> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setAutoStartup(false);
		factory.setConcurrency(22);
		@SuppressWarnings("unchecked")
		ConsumerFactory<String, String> cf = mock(ConsumerFactory.class);
		factory.setConsumerFactory(cf);
		factory.setPhase(42);
		factory.getContainerProperties().setAckCount(123);
		AtomicBoolean customized = new AtomicBoolean();
		factory.setContainerCustomizer(container -> customized.set(true));
		ConcurrentMessageListenerContainer<String, String> container = factory.createContainer("foo");
		assertThat(container.isAutoStartup()).isFalse();
		assertThat(container.getPhase()).isEqualTo(42);
		assertThat(container.getContainerProperties().getAckCount()).isEqualTo(123);
		assertThat(KafkaTestUtils.getPropertyValue(container, "concurrency", Integer.class)).isEqualTo(22);
		assertThat(customized).isTrue();
		ConcurrentMessageListenerContainer<String, String> container2 = factory.createContainer("foo");
		assertThat(container.getContainerProperties().getKafkaConsumerProperties())
				.isNotSameAs(container2.getContainerProperties().getKafkaConsumerProperties());
	}

	@SuppressWarnings("unchecked")
	@Test
	void clientIdAndGroupIdTransferred() {
		ConcurrentKafkaListenerContainerFactory<String, String> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.getContainerProperties().setClientId("myClientId");
		factory.getContainerProperties().setGroupId("myGroup");
		factory.setConsumerFactory(mock(ConsumerFactory.class));
		AbstractKafkaListenerEndpoint<String, String> endpoint = new AbstractKafkaListenerEndpoint<String, String>() {

			@Override
			protected MessagingMessageListenerAdapter<String, String> createMessageListener(
					MessageListenerContainer container, MessageConverter messageConverter) {

				RecordMessagingMessageListenerAdapter<String, String> adapter =
						new RecordMessagingMessageListenerAdapter<String, String>(null, null);
				return adapter;
			}

		};
		endpoint.setTopics("test");
		endpoint.setClientIdPrefix("");
		endpoint.setGroupId("");
		ConcurrentMessageListenerContainer<String, String> container = factory.createListenerContainer(
				endpoint);
		assertThat(container.getContainerProperties().getClientId()).isEqualTo("myClientId");
		assertThat(container.getContainerProperties().getGroupId()).isEqualTo("myGroup");
	}

	@Test
	@ResourceLock(Resources.LOCALE)
	void ackModeIsIndependentOfDefaultLocale() {
		var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
		factory.setConsumerFactory(mock());
		KafkaListenerEndpoint endpoint = mock();
		given(endpoint.getTopics()).willReturn(List.of("test"));
		given(endpoint.getConcurrency()).willReturn(1);
		given(endpoint.getAckMode()).willReturn("manual_immediate");

		Locale original = Locale.getDefault();
		try {
			Locale.setDefault(Locale.forLanguageTag("tr-TR"));
			var container = factory.createListenerContainer(endpoint);
			assertThat(container.getContainerProperties().getAckMode())
					.isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
		}
		finally {
			Locale.setDefault(original);
		}
	}

	@Test
	void kafkaAdminTransferred() {
		ConcurrentKafkaListenerContainerFactory<String, String> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(mock());
		KafkaAdmin kafkaAdmin = mock();
		factory.setKafkaAdmin(kafkaAdmin);
		ConcurrentMessageListenerContainer<String, String> container = factory.createContainer("testTopic");
		assertThat(container.getKafkaAdmin()).isSameAs(kafkaAdmin);
	}

}
