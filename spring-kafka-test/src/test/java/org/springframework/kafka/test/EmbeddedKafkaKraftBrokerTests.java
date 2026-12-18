/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.test;

import java.nio.file.Path;
import java.util.Map;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.StringUtils;

import static org.assertj.core.api.Assertions.assertThat;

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
