/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.event.ContainerStoppedEvent;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.LogLevels;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Minju Kim
 *
 * @since 2.7.3
 *
 */
@SpringJUnitConfig
@EmbeddedKafka(topics = "ContainerGroupSequencerTests")
public class ContainerGroupSequencerTests {

	private static final LogAccessor LOGGER = new LogAccessor(LogFactory.getLog(ContainerGroupSequencerTests.class));

	@Test
	@LogLevels(classes = { ContainerGroupSequencerTests.class, ContainerGroupSequencer.class }, level = "DEBUG")
	void sequenceCompletes(@Autowired Config config, @Autowired KafkaTemplate<Integer, String> template,
			@Autowired ContainerGroupSequencer sequencer)
			throws InterruptedException, ExecutionException, TimeoutException {

		// Publish before the first group starts. The sequencer stops a group once it is
		// idle, and 'checkIdle()' runs from container start rather than from assignment,
		// so a slow group join would let g1 be stopped before it ever polled the record;
		// g2 would then be the only group to see it and the order assertions below would
		// be comparing the wrong receipts.
		template.send("ContainerGroupSequencerTests", "test").get(30, TimeUnit.SECONDS);
		sequencer.start();
		assertThat(config.stopped.await(60, TimeUnit.SECONDS))
				.as("stopped latch still has a count of %d", config.stopped.getCount())
				.isTrue();
		List<String> order = config.order;
		String expected = order.get(0);
		assertThat(expected)
				.as("out of order %s", expected)
				.isIn("one", "two");
		expected = order.get(1);
		assertThat(expected)
				.as("out of order %s", expected)
				.isIn("one", "two");
		expected = order.get(2);
		assertThat(expected)
				.as("out of order %s", expected)
				.isIn("three", "four");
		expected = order.get(3);
		assertThat(expected)
				.as("out of order %s", expected)
				.isIn("three", "four");
		assertThat(config.receivedAt.get(3) - config.receivedAt.get(0)).isGreaterThanOrEqualTo(1000);
	}

	@Test
	void initializeDisablesAutoStartupOfAllContainersInTheGroups() {
		ContainerProperties withIntervalProperties = new ContainerProperties("orders");
		withIntervalProperties.setIdleEventInterval(1000L);
		MessageListenerContainer withInterval = mock();
		given(withInterval.getListenerId()).willReturn("withInterval");
		given(withInterval.getContainerProperties()).willReturn(withIntervalProperties);
		ContainerProperties withoutIntervalProperties = new ContainerProperties("orders");
		MessageListenerContainer withoutInterval = mock();
		given(withoutInterval.getListenerId()).willReturn("withoutInterval");
		given(withoutInterval.getContainerProperties()).willReturn(withoutIntervalProperties);
		ListenerContainerRegistry registry = mock();
		given(registry.getListenerContainer("withInterval")).willReturn(withInterval);
		given(registry.getListenerContainer("withoutInterval")).willReturn(withoutInterval);
		ApplicationContext applicationContext = mock();
		given(applicationContext.getBean("ordersGroup.group", ContainerGroup.class))
				.willReturn(new ContainerGroup("ordersGroup", withInterval, withoutInterval));
		ContainerGroupSequencer sequencer = new ContainerGroupSequencer(registry, 5000L, "ordersGroup");
		sequencer.setApplicationContext(applicationContext);
		sequencer.initialize();
		verify(withInterval).setAutoStartup(false);
		verify(withoutInterval).setAutoStartup(false);
		assertThat(withIntervalProperties.getIdleEventInterval()).isEqualTo(1000L);
		assertThat(withoutIntervalProperties.getIdleEventInterval()).isEqualTo(5000L);
	}

	@Test
	void firstGroupStartsAfterSequencerRestart() {
		restartAndVerifyOnlyFirstGroupRunning(context -> {
			ContainerGroupSequencer sequencer = context.getBean(ContainerGroupSequencer.class);
			sequencer.stop();
			sequencer.start();
		});
	}

	@Test
	void firstGroupStartsAfterContextPauseAndRestart() {
		restartAndVerifyOnlyFirstGroupRunning(context -> {
			context.pause();
			context.restart();
		});
	}

	@Test
	void onlyFirstGroupStartsAfterContextStopAndStart() {
		restartAndVerifyOnlyFirstGroupRunning(context -> {
			context.stop();
			context.start();
		});
	}

	private void restartAndVerifyOnlyFirstGroupRunning(Consumer<ConfigurableApplicationContext> restart) {
		try (ConfigurableApplicationContext context = new AnnotationConfigApplicationContext(RestartConfig.class)) {
			KafkaListenerEndpointRegistry registry = context.getBean(KafkaListenerEndpointRegistry.class);
			MessageListenerContainer first = registry.getListenerContainer("first");
			MessageListenerContainer second = registry.getListenerContainer("second");
			Object child = ((ConcurrentMessageListenerContainer<?, ?>) first).getContainers().get(0);
			context.publishEvent(new ListenerContainerIdleEvent(child, first, 0L, "first", null, null, false));
			await().until(() -> !first.isRunning() && second.isRunning());

			restart.accept(context);

			assertThat(first.isRunning()).isTrue();
			assertThat(second.isRunning()).isFalse();
		}
	}

	// Not a @Configuration; it would be added to this test's own context
	@EnableKafka
	static class RestartConfig {

		@KafkaListener(id = "first", topics = "restart", containerGroup = "g1")
		void listen1(String in) {
		}

		@KafkaListener(id = "second", topics = "restart", containerGroup = "g2")
		void listen2(String in) {
		}

		@Bean
		ContainerGroupSequencer sequencer(KafkaListenerEndpointRegistry registry) {
			return new ContainerGroupSequencer(registry, 60_000, "g1", "g2");
		}

		@Bean
		ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory() {
			ConsumerFactory<Integer, String> cf = mock();
			given(cf.createConsumer(any(), any(), any(), any()))
					.willAnswer(invocation -> new MockConsumer<Integer, String>("earliest"));
			ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(cf);
			return factory;
		}

	}

	@Configuration
	@EnableKafka
	public static class Config {

		final CountDownLatch stopped = new CountDownLatch(12); // 8 children, 4 parents

		final List<String> order = Collections.synchronizedList(new ArrayList<>());

		final List<Long> receivedAt = Collections.synchronizedList(new ArrayList<>());

		@KafkaListener(id = "one", topics = "ContainerGroupSequencerTests", containerGroup = "g1", concurrency = "2")
		public void listen1(String in) {
			LOGGER.debug(in);
			this.order.add("one");
			this.receivedAt.add(System.currentTimeMillis());
		}

		@KafkaListener(id = "two", topics = "ContainerGroupSequencerTests", containerGroup = "g1", concurrency = "2")
		public void listen2(String in) {
			LOGGER.debug(in);
			this.order.add("two");
			this.receivedAt.add(System.currentTimeMillis());
		}

		@KafkaListener(id = "three", topics = "ContainerGroupSequencerTests", containerGroup = "g2", concurrency = "2")
		public void listen3(String in) {
			LOGGER.debug(in);
			this.order.add("three");
			this.receivedAt.add(System.currentTimeMillis());
		}

		@KafkaListener(id = "four", topics = "ContainerGroupSequencerTests", containerGroup = "g2", concurrency = "2")
		public void listen4(String in) {
			LOGGER.debug(in);
			this.order.add("four");
			this.receivedAt.add(System.currentTimeMillis());
		}

		@EventListener
		public void stopped(ContainerStoppedEvent event) {
			LOGGER.debug(() -> event.toString());
			this.stopped.countDown();
		}

		@Bean
		ContainerGroupSequencer sequencer(KafkaListenerEndpointRegistry registry) {
			// Before any data arrives the interval is multiplied by
			// 'idleBeforeDataMultiplier' (5.0), so each group has 7.5s to join and poll
			// the record before the sequencer considers it idle and moves on.
			ContainerGroupSequencer sequencer = new ContainerGroupSequencer(registry, 1500, "g1", "g2");
			sequencer.setStopLastGroupWhenIdle(true);
			sequencer.setAutoStartup(false);
			return sequencer;
		}

		@Bean
		ProducerFactory<Integer, String> pf(EmbeddedKafkaBroker broker) {
			return new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker));
		}

		@Bean
		KafkaTemplate<Integer, String> template(ProducerFactory<Integer, String> pf) {
			return new KafkaTemplate<>(pf);
		}

		@Bean
		ConsumerFactory<Integer, String> cf(EmbeddedKafkaBroker broker) {
			return new DefaultKafkaConsumerFactory<>(KafkaTestUtils.consumerProps(broker, "", false));
		}

		@Bean
		ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory(
				ConsumerFactory<Integer, String> cf) {

			ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(cf);
			factory.getContainerProperties().setPollTimeout(200);
			return factory;
		}

	}

}
