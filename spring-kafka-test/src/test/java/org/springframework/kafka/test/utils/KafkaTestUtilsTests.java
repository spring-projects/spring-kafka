/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.test.utils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;

/**
 * @author Gary Russell
 * @author Artem Bilan
 * @since 2.2.7
 *
 */
@EmbeddedKafka(topics = {"singleTopic1", "singleTopic2", "singleTopic3", "singleTopic4", "singleTopic5",
		"multiTopic1"})
public class KafkaTestUtilsTests {

	@Test
	void testGetSingleWithMoreThanOneTopic(EmbeddedKafkaBroker broker) {
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);
		producer.send(new ProducerRecord<>("singleTopic1", 0, 1, "foo"));
		producer.send(new ProducerRecord<>("singleTopic2", 0, 1, "foo"));
		producer.close();
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, "ktuTests1", false);
		KafkaConsumer<Integer, String> consumer = new KafkaConsumer<>(consumerProps);
		broker.consumeFromAllEmbeddedTopics(consumer);
		KafkaTestUtils.getSingleRecord(consumer, "singleTopic1");
		KafkaTestUtils.getSingleRecord(consumer, "singleTopic2");
		Map<TopicPartition, Long> endOffsets = KafkaTestUtils.getEndOffsets(consumer, "singleTopic1");
		assertThat(endOffsets).hasSize(2);
		assertThat(endOffsets.get(new TopicPartition("singleTopic1", 0))).isEqualTo(1L);
		assertThat(endOffsets.get(new TopicPartition("singleTopic1", 1))).isEqualTo(0L);
		consumer.close();
	}

	@Test
	void testGetSingleWithMoreThanOneTopicRecordNotThereYet(EmbeddedKafkaBroker broker) {
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);
		producer.send(new ProducerRecord<>("singleTopic4", 0, 1, "foo"));
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, "ktuTests2", false);
		KafkaConsumer<Integer, String> consumer = new KafkaConsumer<>(consumerProps);
		broker.consumeFromEmbeddedTopics(consumer, "singleTopic4", "singleTopic5");
		long t1 = System.currentTimeMillis();
		assertThatExceptionOfType(IllegalStateException.class).isThrownBy(() ->
				KafkaTestUtils.getSingleRecord(consumer, "singleTopic5", Duration.ofSeconds(2)));
		assertThat(System.currentTimeMillis() - t1).isGreaterThanOrEqualTo(2000L);
		producer.send(new ProducerRecord<>("singleTopic5", 1, "foo"));
		producer.close();
		KafkaTestUtils.getSingleRecord(consumer, "singleTopic4");
		KafkaTestUtils.getSingleRecord(consumer, "singleTopic5");
		Map<TopicPartition, Long> endOffsets = KafkaTestUtils.getEndOffsets(consumer, "singleTopic4", 0, 1);
		assertThat(endOffsets).hasSize(2);
		assertThat(endOffsets.get(new TopicPartition("singleTopic4", 0))).isEqualTo(1L);
		assertThat(endOffsets.get(new TopicPartition("singleTopic4", 1))).isEqualTo(0L);
		consumer.close();
	}

	@Test
	public void testGetOneRecord(EmbeddedKafkaBroker broker) throws Exception {
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);
		producer.send(new ProducerRecord<>("singleTopic3", 0, 1, "foo"));
		producer.close();
		ConsumerRecord<?, ?> oneRecord = KafkaTestUtils.getOneRecord(broker.getBrokersAsString(), "getOne",
				"singleTopic3", 0, false, true, Duration.ofSeconds(30));
		assertThat(oneRecord.value()).isEqualTo("foo");
		assertThat(KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), "getOne", "singleTopic3", 0))
				.isNotNull()
				.extracting(OffsetAndMetadata::offset)
				.isEqualTo(1L);
		oneRecord = KafkaTestUtils.getOneRecord(broker.getBrokersAsString(), "getOne",
				"singleTopic3", 0, true, true, Duration.ofSeconds(30));
		assertThat(oneRecord.value()).isEqualTo("foo");
		assertThat(KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(), "getOne", "singleTopic3", 0))
				.isNotNull()
				.extracting(OffsetAndMetadata::offset)
				.isEqualTo(1L);
	}

	@Test
	public void testMultiMinRecords(EmbeddedKafkaBroker broker) {
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);
		producer.send(new ProducerRecord<>("multiTopic1", 0, 1, "foo"));
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, "ktuTests3", false);
		KafkaConsumer<Integer, String> consumer = new KafkaConsumer<>(consumerProps);
		broker.consumeFromAnEmbeddedTopic(consumer, "multiTopic1");
		new Thread(() -> {
			try {
				Thread.sleep(500);
				producer.send(new ProducerRecord<>("multiTopic1", 0, 1, "bar"));
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}).start();
		ConsumerRecords<Integer, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 2);
		TopicPartition partition = new TopicPartition("multiTopic1", 0);
		consumer.commitSync(records.nextOffsets());
		OffsetAndMetadata committed = consumer.committed(Set.of(partition)).get(partition);
		producer.close();
		consumer.close();
		assertThat(records.count()).isEqualTo(2);
		assertThat(committed).isNotNull().extracting(OffsetAndMetadata::offset).isEqualTo(2L);
	}

	@Test
	void getRecordsRetainsNextOffsetsAcrossPolls() {
		Consumer<Integer, String> consumer = mock();
		TopicPartition partition = new TopicPartition("topic", 0);
		TopicPartition other = new TopicPartition("topic", 1);
		OffsetAndMetadata otherOffset = new OffsetAndMetadata(7L, "other");
		OffsetAndMetadata lastOffset = new OffsetAndMetadata(4L, "last");
		var first = new ConsumerRecords<Integer, String>(Map.of(),
				Map.of(partition, new OffsetAndMetadata(1L), other, otherOffset));
		var record = new ConsumerRecord<>("topic", 0, 2L, 1, "foo");
		var second = new ConsumerRecords<>(Map.of(partition, List.of(record)), Map.of(partition, lastOffset));
		given(consumer.poll(any(Duration.class))).willReturn(first).willReturn(second);

		ConsumerRecords<Integer, String> records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), 1);

		assertThat(records.records(partition)).containsExactly(record);
		assertThat(records.nextOffsets())
				.containsExactlyInAnyOrderEntriesOf(Map.of(partition, lastOffset, other, otherOffset));
	}

	@Test
	public void testGetCurrentOffsetWithAdminClient(EmbeddedKafkaBroker broker) throws Exception {
		Map<String, Object> adminClientProps = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
		try (var adminClient = AdminClient.create(adminClientProps); var producer = new KafkaProducer<>(producerProps)) {
			producer.send(new ProducerRecord<>("singleTopic3", 0, 1, "foo")).get();

			KafkaTestUtils.getOneRecord(broker.getBrokersAsString(), "testGetCurrentOffsetWithAdminClient",
					"singleTopic3", 0, false, true, Duration.ofSeconds(30));
			assertThat(KafkaTestUtils.getCurrentOffset(adminClient, "testGetCurrentOffsetWithAdminClient", "singleTopic3", 0))
					.isNotNull()
					.extracting(OffsetAndMetadata::offset)
					.isEqualTo(1L);
		}
	}

	@Test
	public void topicAutomaticallyCreatedWithProperNumberOfPartitions(EmbeddedKafkaBroker broker) throws Exception {
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);

		Map<String, Object> adminClientProps =
				Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
		try (var adminClient = AdminClient.create(adminClientProps); var producer = new KafkaProducer<>(producerProps)) {
			producer.send(new ProducerRecord<>("auto-topic", "test data")).get();

			List<TopicPartitionInfo> partitions =
					adminClient.describeTopics(List.of("auto-topic"))
					.allTopicNames()
					.get()
					.get("auto-topic")
					.partitions();

			assertThat(partitions).hasSize(2);
		}

	}

}
