/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.test;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.InvalidReplicaAssignmentException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.StringUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;

/**
 * @author Gary Russell
 * @author Wouter Coekaerts
 * @author Soby Chacko
 * @since 3.1
 *
 */
public class EmbeddedKafkaKraftBrokerTests {

	@Test
	void testUpDown() {
		EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 1, "topic1");
		kafka.afterPropertiesSet();
		assertThat(StringUtils.hasText(kafka.getBrokersAsString())).isTrue();
		kafka.destroy();
	}

	@Test
	@DisabledOnOs(value = OS.WINDOWS,
			disabledReason = "Kafka keeps KRaft log files open after shutdown on Windows, so they cannot be deleted")
	void baseDirectoryIsOwnedByBrokerAndDeletedOnDestroy() {
		EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 1);
		kafka.afterPropertiesSet();
		Path baseDirectory = Path.of(kafka.getCluster().nodes().baseDirectory());
		assertThat(baseDirectory.getFileName().toString()).startsWith("spring.kafka.kraft.");
		assertThat(baseDirectory).isDirectory();
		kafka.destroy();
		assertThat(baseDirectory).doesNotExist();
	}

	@Test
	void addTopicsWithExplicitReplicaAssignments() {
		EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 1);
		kafka.afterPropertiesSet();
		try {
			Map<Integer, List<Integer>> assignments = Map.of(0, List.of(0), 1, List.of(0));
			NewTopic invalid = new NewTopic("retry", Map.of(0, List.of(1)));
			assertThatExceptionOfType(KafkaException.class)
					.isThrownBy(() -> kafka.addTopics(new NewTopic("first", assignments), invalid))
					.withRootCauseInstanceOf(InvalidReplicaAssignmentException.class);
			Map<String, Exception> results = kafka.addTopicsWithResults(invalid, new NewTopic("second", assignments));
			assertThat(results).containsOnlyKeys("retry", "second").containsEntry("second", null);
			assertThat(results.get("retry")).hasRootCauseInstanceOf(InvalidReplicaAssignmentException.class);
			assertThat(kafka.getTopics()).containsExactlyInAnyOrder("first", "second");
			kafka.addTopics(new NewTopic("retry", assignments));

			try (var consumer = new KafkaConsumer<>(KafkaTestUtils.consumerProps(kafka, "assignments", false))) {
				List.of("first", "second", "retry").forEach(name -> await().untilAsserted(() -> {
					List<PartitionInfo> partitions = consumer.partitionsFor(name);
					assertThat(partitions).as(name).extracting(PartitionInfo::partition)
							.containsExactlyInAnyOrder(0, 1);
					assertThat(partitions).allSatisfy(partition ->
							assertThat(partition.replicas()).extracting(Node::id).containsExactly(0));
				}));
			}
		}
		finally {
			kafka.destroy();
		}
	}

	@Test
	void testConsumeFromEmbeddedWithSeekToEnd() {
		EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 1, "seekTestTopic");
		kafka.afterPropertiesSet();
		Map<String, Object> producerProps = KafkaTestUtils.producerProps(kafka);
		KafkaProducer<Integer, String> producer = new KafkaProducer<>(producerProps);
		producer.send(new ProducerRecord<>("seekTestTopic", 0, 1, "beforeSeekToEnd"));
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(kafka, "seekTest", false);
		KafkaConsumer<Integer, String> consumer = new KafkaConsumer<>(consumerProps);
		kafka.consumeFromAnEmbeddedTopic(consumer, true /* seekToEnd */, "seekTestTopic");
		producer.send(new ProducerRecord<>("seekTestTopic", 0, 1, "afterSeekToEnd"));
		producer.close();
		assertThat(KafkaTestUtils.getSingleRecord(consumer, "seekTestTopic").value())
				.isEqualTo("afterSeekToEnd");
		consumer.close();
	}

}
