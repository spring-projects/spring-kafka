/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.micrometer;

import java.util.HashMap;
import java.util.Map;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.springframework.kafka.core.ShareConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.ShareKafkaMessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration tests verifying that a {@link KafkaMessageListenerContainer} and a
 * {@link ShareKafkaMessageListenerContainer} record the lifecycle start/stop counters against
 * the application context's {@link MeterRegistry}.
 *
 * @author Soby Chacko
 * @author Junhyuk Park
 *
 * @since 4.2.0
 */
@SpringJUnitConfig
@EmbeddedKafka(topics = ContainerLifecycleMetricsIntegrationTests.TOPIC, partitions = 1,
		brokerProperties = {
				"share.coordinator.state.topic.replication.factor=1",
				"share.coordinator.state.topic.min.isr=1",
				"group.share.min.heartbeat.interval.ms=500",
				"group.share.heartbeat.interval.ms=500"
		})
@DirtiesContext
class ContainerLifecycleMetricsIntegrationTests {

	static final String TOPIC = "container.lifecycle.metrics.topic";

	@Test
	void startAndStopCountersAccumulateAcrossRestarts(@Autowired ApplicationContext context,
			@Autowired ConsumerFactory<Integer, String> consumerFactory,
			@Autowired MeterRegistry meterRegistry) {

		ContainerProperties props = new ContainerProperties(TOPIC);
		props.setMessageListener((MessageListener<Integer, String>) (ConsumerRecord<Integer, String> record) -> {
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(consumerFactory, props);
		container.setApplicationContext(context);
		container.setBeanName("lifecycleMetricsTest");

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		Counter startCounter = meterRegistry.find("spring.kafka.container.start.count")
				.tag("name", "lifecycleMetricsTest")
				.counter();
		Counter stopCounter = meterRegistry.find("spring.kafka.container.stop.count")
				.tag("name", "lifecycleMetricsTest")
				.counter();

		assertThat(startCounter).isNotNull();
		assertThat(stopCounter).isNotNull();
		assertThat(startCounter.count()).isEqualTo(2.0);
		assertThat(stopCounter.count()).isEqualTo(2.0);
	}

	@Test
	void countersAreNotRegisteredWhenMicrometerDisabled(@Autowired ApplicationContext context,
			@Autowired ConsumerFactory<Integer, String> consumerFactory,
			@Autowired MeterRegistry meterRegistry) {

		ContainerProperties props = new ContainerProperties(TOPIC);
		props.setMicrometerEnabled(false);
		props.setMessageListener((MessageListener<Integer, String>) (ConsumerRecord<Integer, String> record) -> {
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(consumerFactory, props);
		container.setApplicationContext(context);
		container.setBeanName("lifecycleMetricsDisabledTest");

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		assertThat(meterRegistry.find("spring.kafka.container.start.count")
				.tag("name", "lifecycleMetricsDisabledTest").counter()).isNull();
		assertThat(meterRegistry.find("spring.kafka.container.stop.count")
				.tag("name", "lifecycleMetricsDisabledTest").counter()).isNull();
	}

	@Test
	void shareContainerStartAndStopCountersAccumulateAcrossRestarts(@Autowired ApplicationContext context,
			@Autowired ShareConsumerFactory<String, String> shareConsumerFactory,
			@Autowired MeterRegistry meterRegistry) {

		ShareKafkaMessageListenerContainer<String, String> container =
				shareContainer(context, shareConsumerFactory, "shareLifecycleMetricsTest", true);

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		Counter startCounter = meterRegistry.find("spring.kafka.container.start.count")
				.tag("name", "shareLifecycleMetricsTest")
				.counter();
		Counter stopCounter = meterRegistry.find("spring.kafka.container.stop.count")
				.tag("name", "shareLifecycleMetricsTest")
				.counter();

		assertThat(startCounter).isNotNull();
		assertThat(stopCounter).isNotNull();
		assertThat(startCounter.count()).isEqualTo(2.0);
		assertThat(stopCounter.count()).isEqualTo(2.0);
	}

	@Test
	void shareContainerCountersAreNotRegisteredWhenMicrometerDisabled(@Autowired ApplicationContext context,
			@Autowired ShareConsumerFactory<String, String> shareConsumerFactory,
			@Autowired MeterRegistry meterRegistry) {

		ShareKafkaMessageListenerContainer<String, String> container =
				shareContainer(context, shareConsumerFactory, "shareLifecycleMetricsDisabledTest", false);

		container.start();
		await().until(container::isRunning);
		container.stop();
		await().until(() -> !container.isRunning());

		assertThat(meterRegistry.find("spring.kafka.container.start.count")
				.tag("name", "shareLifecycleMetricsDisabledTest").counter()).isNull();
		assertThat(meterRegistry.find("spring.kafka.container.stop.count")
				.tag("name", "shareLifecycleMetricsDisabledTest").counter()).isNull();
	}

	private static ShareKafkaMessageListenerContainer<String, String> shareContainer(ApplicationContext context,
			ShareConsumerFactory<String, String> shareConsumerFactory, String beanName, boolean micrometerEnabled) {

		ContainerProperties props = new ContainerProperties(TOPIC);
		props.setMicrometerEnabled(micrometerEnabled);
		props.setMessageListener((MessageListener<String, String>) (ConsumerRecord<String, String> record) -> {
		});
		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, props);
		container.setApplicationContext(context);
		container.setBeanName(beanName);
		return container;
	}

	@Configuration
	static class Config {

		@Bean
		ConsumerFactory<Integer, String> consumerFactory(EmbeddedKafkaBroker broker) {
			return new DefaultKafkaConsumerFactory<>(
					KafkaTestUtils.consumerProps(broker, "lifecycleMetrics", false));
		}

		@Bean
		ShareConsumerFactory<String, String> shareConsumerFactory(EmbeddedKafkaBroker broker) {
			Map<String, Object> props = new HashMap<>();
			props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
			props.put(ConsumerConfig.GROUP_ID_CONFIG, "shareLifecycleMetrics");
			props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
			props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
			return new DefaultShareConsumerFactory<>(props);
		}

		@Bean
		MeterRegistry meterRegistry() {
			return new SimpleMeterRegistry();
		}

	}

}
