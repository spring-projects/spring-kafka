/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.MapPropertySource;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.adapter.FilteringBatchMessageListenerAdapter;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Verify that the index of a {@link BatchListenerFailedException} refers to the records
 * delivered to the listener when a {@link BatchInterceptor} or a
 * {@link RecordFilterStrategy} has removed earlier records from the batch.
 *
 * @author Minsu Kim
 * @author Soby Chacko
 *
 * @since 4.0.10
 */
@EmbeddedKafka(partitions = 1,
		brokerProperties = { "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1" })
class BatchListenerFailedExceptionFilteredBatchTests {

	@ParameterizedTest(name = "{0}, retries={1}, transactional={2}")
	@CsvSource({ "BATCH_INTERCEPTOR, 0, false", "BATCH_INTERCEPTOR, 1, false", "RECORD_FILTER_STRATEGY, 0, false",
			"RECORD_FILTER_STRATEGY, 1, false", "BOTH, 0, false", "BOTH, 1, false", "BATCH_INTERCEPTOR, 0, true",
			"RECORD_FILTER_STRATEGY, 0, true", "BOTH, 0, true" })
	void failedIndexRefersToTheDeliveredRecords(Filter filter, int retries, boolean transactional) {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		String topic = "filteredBatchIndex" + filter.ordinal() + retries + transactional;
		broker.addTopics(topic, topic + "-dlt");
		DefaultKafkaProducerFactory<Integer, String> producerFactory =
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker));
		if (transactional) {
			producerFactory.setTransactionIdPrefix(topic + "-tx-");
		}
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(producerFactory);
		template.setAllowNonTransactional(true);
		sendRecords(template, topic);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);
		if (transactional) {
			containerProps.setKafkaAwareTransactionManager(new KafkaTransactionManager<>(producerFactory));
		}
		List<String> processed = new CopyOnWriteArrayList<>();
		BatchMessageListener<Integer, String> listener = records -> {
			for (int i = 0; i < records.size(); i++) {
				if ("failed".equals(records.get(i).value())) {
					throw new BatchListenerFailedException("test", i);
				}
				processed.add(records.get(i).value());
			}
		};
		if (filter.filtered.isEmpty()) {
			containerProps.setMessageListener(listener);
		}
		else {
			containerProps.setMessageListener(new FilteringBatchMessageListenerAdapter<>(listener,
					filter.recordFilterStrategy()));
		}
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumerProps(broker, topic)),
						containerProps);
		if (!filter.intercepted.isEmpty()) {
			container.setBatchInterceptor(filter.batchInterceptor());
			// an interceptor that runs before the transaction already removes the records from the poll
			container.setInterceptBeforeTx(false);
		}
		container.setCommonErrorHandler(new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template),
				new FixedBackOff(0, retries)));
		try {
			assertOnlyFailedRecordRecovered(broker, topic, container, processed);
		}
		finally {
			template.destroy();
			producerFactory.destroy();
		}
	}

	@ParameterizedTest
	@EnumSource(Filter.class)
	void failedIndexRefersToTheDeliveredValuesOfAPojoListener(Filter filter) {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		String topic = "filteredBatchPojoIndex" + filter.ordinal();
		broker.addTopics(topic, topic + "-dlt");
		DefaultKafkaProducerFactory<Integer, String> producerFactory =
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker));
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(producerFactory);
		sendRecords(template, topic);
		try (var context = new AnnotationConfigApplicationContext()) {
			context.getEnvironment().getPropertySources().addFirst(
					new MapPropertySource("filteredBatch", Map.of("filtered.batch.topic", topic)));
			context.registerBean(Scenario.class, () -> new Scenario(broker, template, topic, filter));
			context.register(PojoListenerConfig.class);
			context.refresh();
			MessageListenerContainer container = context.getBean(KafkaListenerEndpointRegistry.class)
					.getListenerContainer("filteredBatchPojo");
			assertThat(container).isNotNull();
			assertOnlyFailedRecordRecovered(broker, topic, container, context.getBean(PojoListener.class).processed);
		}
		finally {
			template.destroy();
			producerFactory.destroy();
		}
	}

	@Test
	void subListFilterResolvesTheIndexWithoutChangingTheRecords() {
		List<ConsumerRecord<String, String>> records = new ArrayList<>(polledRecords());
		BatchListenerFailedException failure = new BatchListenerFailedException("test", 1);
		FilteringBatchMessageListenerAdapter<String, String> adapter = new FilteringBatchMessageListenerAdapter<>(
				data -> {
					throw failure;
				}, new SubListFilterStrategy());
		Throwable thrown = catchThrowable(() -> adapter.onMessage(records));
		assertThat(thrown).isInstanceOf(ListenerExecutionFailedException.class).cause().isSameAs(failure);
		ListenerExecutionFailedException.BatchFailureContext context =
				((ListenerExecutionFailedException) thrown).getBatchFailureContext();
		assertThat(context).isNotNull();
		assertThat(context.record()).isSameAs(records.get(2));
		assertThat(records).hasSize(3);
	}

	@Test
	void immutableRecordsWithANewListFilterKeepTheListenerFailure() {
		IllegalArgumentException failure = new IllegalArgumentException("test");
		FilteringBatchMessageListenerAdapter<String, String> adapter = new FilteringBatchMessageListenerAdapter<>(
				data -> {
					throw failure;
				}, new CopyingFilterStrategy());
		assertThat(catchThrowable(() -> adapter.onMessage(polledRecords()))).isSameAs(failure);
	}

	@Test
	void sameFailureThrownForTwoBatchesResolvesEachBatch() {
		List<ConsumerRecord<String, String>> first = polledRecords();
		List<ConsumerRecord<String, String>> second = List.of(
				new ConsumerRecord<>("topic", 0, 10L, null, "processed"),
				new ConsumerRecord<>("topic", 0, 11L, null, "failed"));
		BatchListenerFailedException failure = new BatchListenerFailedException("test", 1);
		RuntimeException firstFailure = ListenerUtils.attachBatchFailureContext(failure, first.subList(1, 3));
		RuntimeException secondFailure = ListenerUtils.attachBatchFailureContext(failure, second);
		assertThat(((ListenerExecutionFailedException) firstFailure).getBatchFailureContext().record())
				.isSameAs(first.get(2));
		assertThat(((ListenerExecutionFailedException) secondFailure).getBatchFailureContext().record())
				.isSameAs(second.get(1));
		assertThat(failure.getRecord()).isNull();
	}

	@Test
	void indexOutsideTheDeliveredRecordsFallsBackToTheWholeBatch() {
		Consumer<?, ?> consumer = mock();
		DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
			throw new KafkaException("not recovered");
		}, new FixedBackOff(0, 0));
		TopicPartition partition = new TopicPartition("topic", 0);
		List<ConsumerRecord<String, String>> polled = polledRecords();
		ConsumerRecords<String, String> records = new ConsumerRecords<>(Map.of(partition, polled), Map.of());
		RuntimeException failure = ListenerUtils.attachBatchFailureContext(
				new BatchListenerFailedException("test", 2), polled.subList(1, 3));
		assertThatExceptionOfType(KafkaException.class)
				.isThrownBy(() -> handler.handleBatch(failure, records, consumer, mock(), () -> { }))
				.withMessageStartingWith("Seek to current after exception");
		verify(consumer).seek(partition, 0L);
		verify(consumer, never()).commitSync(anyMap(), any());
	}

	private static List<ConsumerRecord<String, String>> polledRecords() {
		return List.of(
				new ConsumerRecord<>("topic", 0, 0L, null, "dropped"),
				new ConsumerRecord<>("topic", 0, 1L, null, "processed"),
				new ConsumerRecord<>("topic", 0, 2L, null, "failed"));
	}

	private static void sendRecords(KafkaTemplate<Integer, String> template, String topic) {
		send(template, topic, "intercepted", "intercept");
		send(template, topic, "filtered", "filter");
		send(template, topic, "processed", "handle");
		send(template, topic, "failed", "handle");
		template.flush();
	}

	private static void send(KafkaTemplate<Integer, String> template, String topic, String value, String route) {
		template.send(new ProducerRecord<Integer, String>(topic, 0, null, value,
				List.<Header>of(new RecordHeader("route", route.getBytes(StandardCharsets.UTF_8)))));
	}

	private static Map<String, Object> consumerProps(EmbeddedKafkaBroker broker, String group) {
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, group, false);
		consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 4);
		consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
		return consumerProps;
	}

	private static void assertOnlyFailedRecordRecovered(EmbeddedKafkaBroker broker, String topic,
			MessageListenerContainer container, List<String> processed) {

		String dlt = topic + "-dlt";
		try (var dltConsumer = new DefaultKafkaConsumerFactory<Integer, String>(consumerProps(broker, dlt))
				.createConsumer()) {
			broker.consumeFromAnEmbeddedTopic(dltConsumer, dlt);
			container.start();
			assertThat(KafkaTestUtils.getSingleRecord(dltConsumer, dlt).value()).isEqualTo("failed");
			await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
				OffsetAndMetadata committed =
						KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), topic, topic, 0);
				assertThat(committed).isNotNull();
				assertThat(committed.offset()).isEqualTo(4L);
			});
			assertThat(processed).containsExactly("processed");
		}
		finally {
			container.stop();
		}
	}

	private static String header(ConsumerRecord<?, ?> record) {
		Header route = record.headers().lastHeader("route");
		return route == null ? null : new String(route.value(), StandardCharsets.UTF_8);
	}

	enum Filter {

		BATCH_INTERCEPTOR(Set.of("intercept", "filter"), Set.of()),

		RECORD_FILTER_STRATEGY(Set.of(), Set.of("intercept", "filter")),

		BOTH(Set.of("intercept"), Set.of("filter"));

		final Set<String> intercepted;

		final Set<String> filtered;

		Filter(Set<String> intercepted, Set<String> filtered) {
			this.intercepted = intercepted;
			this.filtered = filtered;
		}

		RecordFilterStrategy<Integer, String> recordFilterStrategy() {
			return record -> this.filtered.contains(header(record));
		}

		BatchInterceptor<Integer, String> batchInterceptor() {
			return (records, consumer) -> {
				Map<TopicPartition, List<ConsumerRecord<Integer, String>>> kept = new LinkedHashMap<>();
				for (ConsumerRecord<Integer, String> record : records) {
					if (!this.intercepted.contains(header(record))) {
						kept.computeIfAbsent(new TopicPartition(record.topic(), record.partition()),
								tp -> new ArrayList<>()).add(record);
					}
				}
				return new ConsumerRecords<>(kept, Map.of());
			};
		}

	}

	static class SubListFilterStrategy implements RecordFilterStrategy<String, String> {

		@Override
		public boolean filter(ConsumerRecord<String, String> consumerRecord) {
			return "dropped".equals(consumerRecord.value());
		}

		@Override
		public List<ConsumerRecord<String, String>> filterBatch(List<ConsumerRecord<String, String>> records) {
			return records.subList(1, records.size());
		}

	}

	static class CopyingFilterStrategy implements RecordFilterStrategy<String, String> {

		@Override
		public boolean filter(ConsumerRecord<String, String> consumerRecord) {
			return false;
		}

		@Override
		public List<ConsumerRecord<String, String>> filterBatch(List<ConsumerRecord<String, String>> records) {
			return new ArrayList<>(records);
		}

	}

	record Scenario(EmbeddedKafkaBroker broker, KafkaTemplate<Integer, String> template, String topic,
			Filter filter) {

	}

	@Configuration(proxyBeanMethods = false)
	@EnableKafka
	static class PojoListenerConfig {

		@Bean
		ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory(Scenario scenario) {
			var factory = new ConcurrentKafkaListenerContainerFactory<Integer, String>();
			factory.setConsumerFactory(
					new DefaultKafkaConsumerFactory<>(consumerProps(scenario.broker(), scenario.topic())));
			factory.setBatchListener(true);
			factory.getContainerProperties().setAckMode(AckMode.BATCH);
			factory.getContainerProperties().setPollTimeout(100);
			Filter filter = scenario.filter();
			if (!filter.filtered.isEmpty()) {
				factory.setRecordFilterStrategy(filter.recordFilterStrategy());
			}
			if (!filter.intercepted.isEmpty()) {
				factory.setBatchInterceptor(filter.batchInterceptor());
			}
			factory.setCommonErrorHandler(new DefaultErrorHandler(
					new DeadLetterPublishingRecoverer(scenario.template()), new FixedBackOff(0, 0)));
			return factory;
		}

		@Bean
		PojoListener pojoListener() {
			return new PojoListener();
		}

	}

	static class PojoListener {

		final List<String> processed = new CopyOnWriteArrayList<>();

		@KafkaListener(id = "filteredBatchPojo", topics = "${filtered.batch.topic}",
				groupId = "${filtered.batch.topic}", autoStartup = "false")
		void listen(List<String> values) {
			for (int i = 0; i < values.size(); i++) {
				if ("failed".equals(values.get(i))) {
					throw new BatchListenerFailedException("test", i);
				}
				this.processed.add(values.get(i));
			}
		}

	}

}
