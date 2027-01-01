/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.AbstractConsumerSeekAwareTests.Config.MultiGroupListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAwareTests.Config.SingleListener;
import org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.stereotype.Component;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * @author Borahm Lee
 * @author Artem Bilan
 * @author Kanaiya Thacker
 * @since 3.3
 */
@DirtiesContext
@SpringJUnitConfig
@EmbeddedKafka(topics = {AbstractConsumerSeekAwareTests.TOPIC},
		partitions = 9,
		brokerProperties = "group.initial.rebalance.delay.ms:4000")
class AbstractConsumerSeekAwareTests {

	static final String TOPIC = "Seek";

	@Autowired
	Config config;

	@Autowired
	KafkaTemplate<String, String> template;

	@Autowired
	MultiGroupListener multiGroupListener;

	@Autowired
	SingleListener singleListener;

	@Autowired
	KafkaListenerEndpointRegistry registry;

	@Test
	public void checkCallbacksAndTopicPartitions() {
		await().timeout(Duration.ofSeconds(15))
				.untilAsserted(() -> {
					Map<ConsumerSeekCallback, List<TopicPartition>> callbacksAndTopics =
							multiGroupListener.getCallbacksAndTopics();
					Set<ConsumerSeekCallback> registeredCallbacks = callbacksAndTopics.keySet();
					Set<TopicPartition> registeredTopicPartitions =
							callbacksAndTopics.values()
									.stream()
									.flatMap(Collection::stream)
									.collect(Collectors.toSet());

					Map<TopicPartition, List<ConsumerSeekCallback>> topicsAndCallbacks =
							multiGroupListener.getTopicsAndCallbacks();
					Set<TopicPartition> getTopicPartitions = topicsAndCallbacks.keySet();
					Set<ConsumerSeekCallback> getCallbacks =
							topicsAndCallbacks.values()
									.stream()
									.flatMap(Collection::stream)
									.collect(Collectors.toSet());

					assertThat(registeredCallbacks).containsExactlyInAnyOrderElementsOf(getCallbacks).isNotEmpty();
					assertThat(registeredTopicPartitions).containsExactlyInAnyOrderElementsOf(getTopicPartitions);
				});
	}

	@Test
	void seekForAllGroups() throws Exception {
		template.send(TOPIC, "test-data");
		template.send(TOPIC, "test-data");
		assertThat(MultiGroupListener.latch1.await(15, TimeUnit.SECONDS)).isTrue();
		assertThat(MultiGroupListener.latch2.await(15, TimeUnit.SECONDS)).isTrue();

		MultiGroupListener.latch1 = new CountDownLatch(2);
		MultiGroupListener.latch2 = new CountDownLatch(2);

		multiGroupListener.seekToBeginning();
		assertThat(MultiGroupListener.latch1.await(15, TimeUnit.SECONDS)).isTrue();
		assertThat(MultiGroupListener.latch2.await(15, TimeUnit.SECONDS)).isTrue();
	}

	@Test
	void seekForSpecificGroup() throws Exception {
		template.send(TOPIC, "test-data");
		template.send(TOPIC, "test-data");
		assertThat(MultiGroupListener.latch1.await(15, TimeUnit.SECONDS)).isTrue();
		assertThat(MultiGroupListener.latch2.await(15, TimeUnit.SECONDS)).isTrue();

		MultiGroupListener.latch1 = new CountDownLatch(2);
		MultiGroupListener.latch2 = new CountDownLatch(2);

		multiGroupListener.seekToBeginningFor("group2");
		assertThat(MultiGroupListener.latch2.await(15, TimeUnit.SECONDS)).isTrue();
		assertThat(MultiGroupListener.latch1.await(1, TimeUnit.SECONDS)).isFalse();
		assertThat(MultiGroupListener.latch1.getCount()).isEqualTo(2);
	}

	@ParameterizedTest
	@ValueSource(strings = { "record", "batch", "filteredRecord", "filteredBatch", "group" })
	void firstPollIsReportedAndCallbacksAreRemovedOnStop(String id) throws Exception {
		SingleListener listener = this.singleListener;
		listener.firstPoll = new CountDownLatch(1);
		MessageListenerContainer container = this.registry.getListenerContainer(id);
		Set<ConsumerSeekCallback> before = Set.copyOf(listener.getCallbacksAndTopics().keySet());

		container.start();
		assertThat(listener.firstPoll.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(listener.getCallbacksAndTopics()).hasSize(before.size() + 1);
		container.stop();

		await().untilAsserted(() -> {
			assertThat(listener.getCallbacksAndTopics().keySet()).isEqualTo(before);
			assertThat(listener.getTopicsAndCallbacks().values().stream().flatMap(Collection::stream))
					.allMatch(before::contains);
		});
	}

	@EnableKafka
	@Configuration
	static class Config {

		@Autowired
		EmbeddedKafkaBroker broker;

		@Bean
		ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
				ConsumerFactory<String, String> consumerFactory) {
			ConcurrentKafkaListenerContainerFactory<String, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(consumerFactory);
			return factory;
		}

		@Bean
		RecordFilterStrategy<String, String> noFilter() {
			return record -> false;
		}

		@Bean
		ConsumerFactory<String, String> consumerFactory() {
			return new DefaultKafkaConsumerFactory<>(KafkaTestUtils.consumerProps(this.broker, "test-group", false));
		}

		@Bean
		ProducerFactory<String, String> producerFactory() {
			return new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(this.broker));
		}

		@Bean
		KafkaTemplate<String, String> template(ProducerFactory<String, String> pf) {
			return new KafkaTemplate<>(pf);
		}

		@Component
		static class MultiGroupListener extends AbstractConsumerSeekAware {

			static CountDownLatch latch1 = new CountDownLatch(2);

			static CountDownLatch latch2 = new CountDownLatch(2);

			@KafkaListener(groupId = "group1", topics = TOPIC, concurrency = "2")
			void listenForGroup1(String in) {
				latch1.countDown();
			}

			@KafkaListener(groupId = "group2", topics = TOPIC, concurrency = "7")
			void listenForGroup2(String in) {
				latch2.countDown();
			}

			void seekToBeginningFor(String groupId) {
				getCallbacksAndTopics().forEach((cb, topics) -> {
					if (groupId.equals(cb.getGroupId())) {
						topics.forEach(tp -> cb.seekToBeginning(tp.topic(), tp.partition()));
					}
				});
			}

		}

		@Component
		static class SingleListener extends AbstractConsumerSeekAware {

			volatile CountDownLatch firstPoll;

			@KafkaListener(id = "record", autoStartup = "false", topicPartitions =
					@org.springframework.kafka.annotation.TopicPartition(topic = TOPIC, partitions = "0"))
			void record(String in) {
			}

			@KafkaListener(id = "batch", autoStartup = "false", batch = "true", topicPartitions =
					@org.springframework.kafka.annotation.TopicPartition(topic = TOPIC, partitions = "0"))
			void batch(List<String> in) {
			}

			@KafkaListener(id = "filteredRecord", autoStartup = "false", filter = "noFilter", topicPartitions =
					@org.springframework.kafka.annotation.TopicPartition(topic = TOPIC, partitions = "0"))
			void filteredRecord(String in) {
			}

			@KafkaListener(id = "filteredBatch", autoStartup = "false", batch = "true", filter = "noFilter",
					topicPartitions =
					@org.springframework.kafka.annotation.TopicPartition(topic = TOPIC, partitions = "0"))
			void filteredBatch(List<String> in) {
			}

			@KafkaListener(id = "group", autoStartup = "false", topics = TOPIC)
			void group(String in) {
			}

			@Override
			public void onFirstPoll() {
				this.firstPoll.countDown();
			}

		}

	}

}
