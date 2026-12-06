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
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.adapter.FilteringBatchMessageListenerAdapter;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Verify that the index of a {@link BatchListenerFailedException} refers to the records
 * delivered to the listener when a {@link BatchInterceptor} or a
 * {@link RecordFilterStrategy} has removed earlier records from the batch.
 *
 * @author Minsu Kim
 *
 * @since 4.2.1
 */
@EmbeddedKafka(partitions = 1)
class BatchListenerFailedExceptionFilteredBatchTests {

	@ParameterizedTest(name = "{0}, retries={1}")
	@CsvSource({ "BATCH_INTERCEPTOR, 0", "BATCH_INTERCEPTOR, 1", "RECORD_FILTER_STRATEGY, 0",
			"RECORD_FILTER_STRATEGY, 1" })
	void failedIndexRefersToTheDeliveredRecords(Filter filter, int retries) {
		EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();
		String topic = "filteredBatchIndex" + filter.ordinal() + retries;
		String dlt = topic + "-dlt";
		broker.addTopics(topic, dlt);
		DefaultKafkaProducerFactory<Integer, String> producerFactory =
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker));
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(producerFactory);
		send(template, topic, "dropped", "skip");
		send(template, topic, "processed", "handle");
		send(template, topic, "failed", "handle");
		template.flush();

		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, topic, false);
		consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 3);
		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);
		List<String> processed = new CopyOnWriteArrayList<>();
		BatchMessageListener<Integer, String> listener = records -> {
			for (int i = 0; i < records.size(); i++) {
				if ("failed".equals(records.get(i).value())) {
					throw new BatchListenerFailedException("test", i);
				}
				processed.add(records.get(i).value());
			}
		};
		if (filter == Filter.RECORD_FILTER_STRATEGY) {
			containerProps.setMessageListener(new FilteringBatchMessageListenerAdapter<>(listener,
					record -> "skip".equals(header(record))));
		}
		else {
			containerProps.setMessageListener(listener);
		}
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(consumerProps), containerProps);
		if (filter == Filter.BATCH_INTERCEPTOR) {
			container.setBatchInterceptor((records, consumer) -> withoutSkippedRecords(records));
		}
		container.setCommonErrorHandler(new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template),
				new FixedBackOff(0, retries)));

		Map<String, Object> dltProps = KafkaTestUtils.consumerProps(broker, dlt, false);
		try (var dltConsumer = new DefaultKafkaConsumerFactory<Integer, String>(dltProps).createConsumer()) {
			broker.consumeFromAnEmbeddedTopic(dltConsumer, dlt);
			container.start();
			assertThat(KafkaTestUtils.getSingleRecord(dltConsumer, dlt).value()).isEqualTo("failed");
			await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
				OffsetAndMetadata committed =
						KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), topic, topic, 0);
				assertThat(committed).isNotNull();
				assertThat(committed.offset()).isEqualTo(3L);
			});
			assertThat(processed).containsExactly("processed");
		}
		finally {
			container.stop();
			template.destroy();
			producerFactory.destroy();
		}
	}

	private static void send(KafkaTemplate<Integer, String> template, String topic, String value, String route) {
		template.send(new ProducerRecord<Integer, String>(topic, 0, null, value,
				List.<Header>of(new RecordHeader("route", route.getBytes(StandardCharsets.UTF_8)))));
	}

	private static String header(ConsumerRecord<?, ?> record) {
		Header route = record.headers().lastHeader("route");
		return route == null ? null : new String(route.value(), StandardCharsets.UTF_8);
	}

	private static ConsumerRecords<Integer, String> withoutSkippedRecords(ConsumerRecords<Integer, String> records) {
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> kept = new LinkedHashMap<>();
		for (ConsumerRecord<Integer, String> record : records) {
			if (!"skip".equals(header(record))) {
				kept.computeIfAbsent(new TopicPartition(record.topic(), record.partition()), tp -> new ArrayList<>())
						.add(record);
			}
		}
		return new ConsumerRecords<>(kept, Map.of());
	}

	enum Filter {

		BATCH_INTERCEPTOR, RECORD_FILTER_STRATEGY

	}

}
