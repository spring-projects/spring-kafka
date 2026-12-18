/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.springframework.kafka.support.ShareAcknowledgment;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

@EmbeddedKafka(
		topics = {
				"share-listener-integration-test",
				"share-container-explicit-test",
				"share-container-implicit-test",
				"share-container-implicit-explicit-factory-test",
				"share-container-constraint-test",
				"share-container-partial-test",
				"share-container-concurrent-test",
				"share-container-error-test",
				"share-container-mixed-ack-test",
				"share-container-lifecycle-test",
				"share-container-recoverer-release-test",
				"share-container-deser-error-test",
				"share-container-ehd-test",
				"share-container-async-commit-test",
				"share-container-async-callback-test"
		},
		partitions = 1,
		brokerProperties = {
				"share.coordinator.state.topic.replication.factor=1",
				"share.coordinator.state.topic.min.isr=1",
				"group.share.min.heartbeat.interval.ms=500",
				"group.share.heartbeat.interval.ms=500",
				// Allow a short record lock for a share group, so tests can let locks expire or renew them
				"group.share.min.record.lock.duration.ms=1000"
		}
)
class ShareKafkaMessageListenerContainerIntegrationTests {

	@Test
	void integrationTestShareKafkaMessageListenerContainer(EmbeddedKafkaBroker broker) throws Exception {
		final String topic = "share-listener-integration-test";
		final String groupId = "shareListenerGroup";
		String bootstrapServers = broker.getBrokersAsString();

		// Produce a record
		var producerProps = new java.util.Properties();
		producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		try (var producer = new KafkaProducer<String, String>(producerProps)) {
			producer.send(new ProducerRecord<>(topic, "key", "integration-test-value")).get();
		}

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		var consumerProps = new java.util.HashMap<String, Object>();
		consumerProps.put("bootstrap.servers", bootstrapServers);
		consumerProps.put("key.deserializer", StringDeserializer.class);
		consumerProps.put("value.deserializer", StringDeserializer.class);
		consumerProps.put("group.id", groupId);

		DefaultShareConsumerFactory<String, String> consumerFactory = new DefaultShareConsumerFactory<>(consumerProps);
		ContainerProperties containerProps = new ContainerProperties(topic);
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<String> received = new AtomicReference<>();
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			received.set(record.value());
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(consumerFactory, containerProps);
		container.setBeanName("integrationTestShareKafkaMessageListenerContainer");
		container.start();

		try {
			assertThat(latch.await(10, java.util.concurrent.TimeUnit.SECONDS)
					&& "integration-test-value".equals(received.get()))
					.as("Message should be received and have expected value")
					.isTrue();
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldSupportManualAcknowledgmentMode(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-explicit-test";
		String groupId = "share-container-explicit-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 3);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch latch = new CountDownLatch(3);
		List<String> received = Collections.synchronizedList(new ArrayList<>());
		List<ShareAcknowledgment> acknowledgments = Collections.synchronizedList(new ArrayList<>());

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			received.add(record.value());
			acknowledgments.add(acknowledgment);

			// Explicitly acknowledge the record
			if (acknowledgment != null) {
				acknowledgment.acknowledge(); // ACCEPT
			}

			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("manualAckTestContainer");
		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(received).hasSize(3);
			assertThat(acknowledgments).hasSize(3)
					.allMatch(Objects::nonNull)
					.allMatch(ShareKafkaMessageListenerContainerIntegrationTests::isAcknowledgedInternal)
					.allMatch(ack -> AcknowledgeType.ACCEPT.equals(getAcknowledgmentTypeInternal(ack)));
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldSupportImplicitAcknowledgmentMode(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-implicit-test";
		String groupId = "share-container-implicit-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 3);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.IMPLICIT);

		CountDownLatch latch = new CountDownLatch(3);
		List<String> received = Collections.synchronizedList(new ArrayList<>());

		// In IMPLICIT mode, the Kafka client auto-accepts all records; a plain MessageListener is sufficient
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			received.add(record.value());
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("implicitAckTestContainer");
		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(received).hasSize(3);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldUseImplicitModeWhenFactoryIsConfiguredWithExplicitMode(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-implicit-explicit-factory-test";
		String groupId = "share-container-implicit-explicit-factory-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 3);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		// One record per poll, so the next poll fails if the client is still in explicit mode
		consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.IMPLICIT);

		CountDownLatch latch = new CountDownLatch(3);
		List<String> received = Collections.synchronizedList(new ArrayList<>());
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			received.add(record.value());
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("implicitWithExplicitFactoryContainer");
		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS)).as("received=%s", received).isTrue();
			assertThat(received).containsExactlyInAnyOrder("value0", "value1", "value2");
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldEnforceExplicitAcknowledgmentConstraints(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-constraint-test";
		String groupId = "share-container-constraint-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 3);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch firstBatchLatch = new CountDownLatch(3);
		CountDownLatch secondBatchLatch = new CountDownLatch(3);
		AtomicInteger processedCount = new AtomicInteger();
		List<ShareAcknowledgment> pendingAcks = Collections.synchronizedList(new ArrayList<>());

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {

			int count = processedCount.incrementAndGet();

			if (count <= 3) {
				// First batch - collect acknowledgments but don't acknowledge yet
				pendingAcks.add(acknowledgment);
				firstBatchLatch.countDown();
			}
			else {
				// Second batch - should only happen after first batch is acknowledged
				acknowledgment.acknowledge();
				secondBatchLatch.countDown();
			}
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("constraintTestContainer");
		container.start();

		// Access the first consumer from the consumers list
		LogAccessor logAccessor = spy(KafkaTestUtils.getPropertyValue(container, "consumers[0].logger",
				LogAccessor.class));

		DirectFieldAccessor accessor = new DirectFieldAccessor(container);
		accessor.setPropertyValue("consumers[0].logger", logAccessor);

		try {
			// Wait for first batch to be processed
			assertThat(firstBatchLatch.await(15, TimeUnit.SECONDS)).isTrue();
			assertThat(pendingAcks).hasSize(3);

			// Produce more records for second batch while first is pending
			produceTestRecords(bootstrapServers, topic, 3);

			// Wait for the next poll to be blocked since no explicit acknowledgment has been made yet.
			// this.logger.trace(() -> "Poll blocked waiting for " + this.pendingAcknowledgments.size() +
			//									" acknowledgments");
			Awaitility.await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
				verify(logAccessor, atLeastOnce()).trace(ArgumentMatchers.<Supplier<CharSequence>>any())
			);

			assertThat(processedCount.get()).isEqualTo(3);

			// Acknowledge first batch
			for (ShareAcknowledgment ack : pendingAcks) {
				ack.acknowledge();
			}

			// Now second batch should be processed
			assertThat(secondBatchLatch.await(15, TimeUnit.SECONDS)).isTrue();
			assertThat(processedCount.get()).isEqualTo(6);

		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldHandlePartialAcknowledgmentCorrectly(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-partial-test";
		String groupId = "share-container-partial-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		// The 4th record's ack is held back to verify poll-blocking behavior;
		// all other records are acknowledged immediately in the listener to
		// comply with the MANUAL mode contract (per-record acknowledgment
		// within the poll batch).
		AtomicReference<ShareAcknowledgment> heldAck = new AtomicReference<>();
		CountDownLatch heldAckLatch = new CountDownLatch(1);
		CountDownLatch nextPollLatch = new CountDownLatch(1);
		AtomicInteger totalProcessed = new AtomicInteger();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {

			int count = totalProcessed.incrementAndGet();

			if (count < 4) {
				// Acknowledge immediately — required in MANUAL mode
				acknowledgment.acknowledge();
			}
			else if (count == 4) {
				// Hold the 4th record's ack to test poll-blocking
				heldAck.set(acknowledgment);
				heldAckLatch.countDown();
			}
			else {
				// This should only happen after the held ack is acknowledged
				acknowledgment.acknowledge();
				nextPollLatch.countDown();
			}
		});

		// Produce records before starting the container so they are available
		// on the first poll, reducing timing sensitivity.
		produceTestRecords(bootstrapServers, topic, 4);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("partialAckTestContainer");
		container.start();

		// Access the first consumer from the consumers list
		LogAccessor logAccessor = spy(KafkaTestUtils.getPropertyValue(container, "consumers[0].logger",
				LogAccessor.class));

		DirectFieldAccessor accessor = new DirectFieldAccessor(container);
		accessor.setPropertyValue("consumers[0].logger", logAccessor);

		try {
			// Wait for the 4th record to be received (its ack is held)
			assertThat(heldAckLatch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(heldAck.get()).isNotNull();

			// Produce more records
			produceTestRecords(bootstrapServers, topic, 1);

			// Wait for the next poll to be blocked since one acknowledgment is still pending.
			// this.logger.trace(() -> "Poll blocked waiting for " + this.pendingAcknowledgments.size() +
			//									" acknowledgments");
			Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
				verify(logAccessor, atLeastOnce()).trace(ArgumentMatchers.<Supplier<CharSequence>>any())
			);

			assertThat(totalProcessed.get()).isEqualTo(4);

			// Acknowledge the held record
			heldAck.get().acknowledge();

			// Now should process new records
			assertThat(nextPollLatch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(totalProcessed.get()).isEqualTo(5);

		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldHandleProcessingErrorsInManualMode(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-error-test";
		String groupId = "share-container-error-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 5);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch latch = new CountDownLatch(5);
		AtomicInteger errorCount = new AtomicInteger();
		AtomicInteger successCount = new AtomicInteger();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {

			// Simulate error for every 3rd record
			if (record.value().endsWith("2")) { // value2
				errorCount.incrementAndGet();
				latch.countDown();
				throw new RuntimeException("Simulated processing error");
			}
			else {
				successCount.incrementAndGet();
				acknowledgment.acknowledge();
			}

			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("manualErrorTestContainer");
		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(errorCount.get()).isEqualTo(1);
			assertThat(successCount.get()).isEqualTo(4);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldUseCustomRecovererReturningReleaseWhenListenerThrows(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-recoverer-release-test";
		String groupId = "share-container-recoverer-release-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		// Factory uses default props (no explicit flag); the container will force explicit mode via override
		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		// ShareAckMode.EXPLICIT is the default: the container manages acks, no acknowledgment arg in listener
		ContainerProperties containerProps = new ContainerProperties(topic);

		AtomicInteger deliveryCount = new AtomicInteger();
		CountDownLatch redeliveredLatch = new CountDownLatch(1);
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			if (deliveryCount.getAndIncrement() == 0) {
				throw new RuntimeException("Simulated transient failure");
			}
			// Second delivery succeeds; container will auto-ACCEPT
			redeliveredLatch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setShareConsumerRecordRecoverer((rec, ex) -> AcknowledgeType.RELEASE);
		container.setBeanName("recovererReleaseTestContainer");
		container.start();

		try {
			// First delivery threw; recoverer returned RELEASE so the record came back; second delivery accepted
			assertThat(redeliveredLatch.await(30, TimeUnit.SECONDS)).isTrue();
			assertThat(deliveryCount.get()).isEqualTo(2);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldRejectUndeserializableRecordAndProcessNextRecord(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-deser-error-test";
		String groupId = "share-container-deser-error-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		// Produce: good, then bad, then good. The bad record is invalid UTF-8 (0xFF not a valid start byte),
		// so StringDeserializer throws during poll(); the container catches RecordDeserializationException,
		// REJECTs it, continues. We must receive both good records to prove the consumer thread did not die.
		byte[] undeserializableValue = new byte[] { (byte) 0xFF, (byte) 0xFE };
		String goodRecordValue = "valid";

		Map<String, Object> producerProps = new HashMap<>();
		producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
		try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProps)) {
			producer.send(new ProducerRecord<>(topic, "good", goodRecordValue.getBytes(StandardCharsets.UTF_8))).get();
			producer.send(new ProducerRecord<>(topic, "bad", undeserializableValue)).get();
			producer.send(new ProducerRecord<>(topic, "good", goodRecordValue.getBytes(StandardCharsets.UTF_8))).get();
		}

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		CountDownLatch twoGoodRecordsLatch = new CountDownLatch(2);
		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			if (goodRecordValue.equals(record.value())) {
				twoGoodRecordsLatch.countDown();
			}
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("deserErrorTestContainer");
		container.start();

		try {
			assertThat(twoGoodRecordsLatch.await(30, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldRouteErrorHandlingDeserializerFailureToRecoverer(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-ehd-test";
		String groupId = "share-container-ehd-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		// The delegate fails for "bad", so ErrorHandlingDeserializer returns a null value with an exception header
		// and poll() succeeds. The record must reach the recoverer, not the listener. A tombstone has no
		// header and must still reach the listener. Records are processed in order on one partition,
		// so once the last record has arrived the first two have been handled.
		try (var producer = createProducer(bootstrapServers)) {
			producer.send(new ProducerRecord<>(topic, "bad-key", "bad")).get();
			producer.send(new ProducerRecord<>(topic, "tombstone", null)).get();
			producer.send(new ProducerRecord<>(topic, "good-key", "good")).get();
		}

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
		consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, FailOnBadDeserializer.class);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		List<String> received = new CopyOnWriteArrayList<>();
		List<String> recovered = new CopyOnWriteArrayList<>();
		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setMessageListener((MessageListener<String, String>) record ->
				received.add(record.key() + "=" + record.value()));

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setShareConsumerRecordRecoverer((record, ex) -> {
			assertThat(ex).isInstanceOf(DeserializationException.class);
			recovered.add(String.valueOf(record.key()));
			return AcknowledgeType.REJECT;
		});
		container.setBeanName("ehdTestContainer");
		container.start();

		try {
			Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> received.contains("good-key=good"));
		}
		finally {
			container.stop();
		}
		assertThat(received).containsExactly("tombstone=null", "good-key=good");
		assertThat(recovered).containsExactly("bad-key");
	}

	@Test
	void shouldSupportMixedAcknowledgmentTypes(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-mixed-ack-test";
		String groupId = "share-container-mixed-ack-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		// Produce test records with different keys to identify them
		try (var producer = createProducer(bootstrapServers)) {
			producer.send(new ProducerRecord<>(topic, "accept", "accept-value")).get();
			producer.send(new ProducerRecord<>(topic, "release", "release-value")).get();
			producer.send(new ProducerRecord<>(topic, "reject", "reject-value")).get();
		}

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch firstRoundLatch = new CountDownLatch(3);
		CountDownLatch redeliveryLatch = new CountDownLatch(1);
		Map<String, AcknowledgeType> ackTypes = new ConcurrentHashMap<>();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {

			String key = record.key();

			if ("accept".equals(key)) {
				acknowledgment.acknowledge();
				ackTypes.put(key, AcknowledgeType.ACCEPT);
				firstRoundLatch.countDown();
			}
			else if ("release".equals(key)) {
				if (!ackTypes.containsKey("release-redelivered")) {
					// First delivery - release it
					acknowledgment.release();
					ackTypes.put("release-redelivered", AcknowledgeType.RELEASE);
					firstRoundLatch.countDown();
				}
				else {
					// Redelivered - accept it
					acknowledgment.acknowledge();
					ackTypes.put(key, AcknowledgeType.ACCEPT);
					redeliveryLatch.countDown();
				}
			}
			else if ("reject".equals(key)) {
				acknowledgment.reject();
				ackTypes.put(key, AcknowledgeType.REJECT);
				firstRoundLatch.countDown();
			}
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("mixedAckTestContainer");
		container.start();

		try {
			// Wait for first round of processing
			assertThat(firstRoundLatch.await(15, TimeUnit.SECONDS)).isTrue();
			assertThat(ackTypes.get("accept")).isEqualTo(AcknowledgeType.ACCEPT);
			assertThat(ackTypes.get("reject")).isEqualTo(AcknowledgeType.REJECT);

			// Wait for redelivery of released record
			assertThat(redeliveryLatch.await(15, TimeUnit.SECONDS)).isTrue();
			assertThat(ackTypes.get("release")).isEqualTo(AcknowledgeType.ACCEPT); // what got released, was accepted eventually.
			assertThat(ackTypes.get("release-redelivered")).isEqualTo(AcknowledgeType.RELEASE);

		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldSupportDifferentListenerTypes(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-implicit-test";
		String groupId = "share-container-listener-types-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		// Test 1: Basic MessageListener
		testBasicMessageListener(factory, topic, bootstrapServers, groupId + "-basic");

		// Test 2: ShareConsumerAwareMessageListener
		testShareConsumerAwareListener(factory, topic, bootstrapServers, groupId + "-aware");

		// Test 3: AcknowledgingShareConsumerAwareMessageListener in implicit mode
		testAckListenerInImplicitMode(factory, topic, bootstrapServers, groupId + "-ack-implicit");
	}

	@Test
	void shouldHandleContainerLifecycle(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-lifecycle-test";
		String groupId = "share-container-lifecycle-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch firstProcessingLatch = new CountDownLatch(1);
		CountDownLatch secondProcessingLatch = new CountDownLatch(1);
		AtomicInteger callCount = new AtomicInteger(0);

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			int count = callCount.incrementAndGet();
			if (count == 1) {
				firstProcessingLatch.countDown();
			}
			else if (count == 2) {
				secondProcessingLatch.countDown();
			}
			acknowledgment.acknowledge();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("lifecycleTestContainer");

		assertThat(container.isRunning()).isFalse();

		container.start();
		assertThat(container.isRunning()).isTrue();

		produceTestRecords(bootstrapServers, topic, 1);
		assertThat(firstProcessingLatch.await(10, TimeUnit.SECONDS)).isTrue();

		container.stop();
		assertThat(container.isRunning()).isFalse();

		container.start();
		assertThat(container.isRunning()).isTrue();

		produceTestRecords(bootstrapServers, topic, 1);
		assertThat(secondProcessingLatch.await(10, TimeUnit.SECONDS)).isTrue();

		container.stop();
	}

	@Test
	void shouldHandleConcurrentAcknowledgmentAttempts(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-concurrent-test";
		String groupId = "share-container-concurrent-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch processedLatch = new CountDownLatch(1);
		AtomicReference<ShareAcknowledgment> ackRef = new AtomicReference<>();
		AtomicInteger successfulAcks = new AtomicInteger();
		AtomicInteger failedAcks = new AtomicInteger();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			ackRef.set(acknowledgment);
			processedLatch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("concurrentAckTestContainer");
		container.start();

		try {
			// Wait for record to be processed
			assertThat(processedLatch.await(10, TimeUnit.SECONDS)).isTrue();
			ShareAcknowledgment ack = ackRef.get();
			assertThat(ack).isNotNull();

			// Try to acknowledge the same record concurrently from multiple threads
			int numThreads = 10;
			ExecutorService executor = Executors.newFixedThreadPool(numThreads);
			CountDownLatch threadLatch = new CountDownLatch(numThreads);

			for (int i = 0; i < numThreads; i++) {
				executor.submit(() -> {
					try {
						ack.acknowledge();
						successfulAcks.incrementAndGet();
					}
					catch (IllegalStateException e) {
						failedAcks.incrementAndGet();
					}
					finally {
						threadLatch.countDown();
					}
				});
			}

			assertThat(threadLatch.await(10, TimeUnit.SECONDS)).isTrue();
			executor.shutdown();

			// Only one acknowledgment should succeed
			assertThat(successfulAcks.get()).isEqualTo(1);
			assertThat(failedAcks.get()).isEqualTo(numThreads - 1);
			// Check internal state through reflection since isAcknowledged() is no longer public
			assertThat(isAcknowledgedInternal(ack)).isTrue();

		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldAllowRenewThenTerminalAcknowledgment(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-renew-then-ack-test";
		String groupId = "share-container-renew-then-ack-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch processedLatch = new CountDownLatch(1);
		AtomicReference<ShareAcknowledgment> ackRef = new AtomicReference<>();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			ackRef.set(acknowledgment);
			processedLatch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("renewThenAckTestContainer");
		container.start();

		try {
			assertThat(processedLatch.await(10, TimeUnit.SECONDS)).isTrue();
			ShareAcknowledgment ack = ackRef.get();
			assertThat(ack).isNotNull();

			// RENEW is non-terminal: call renew() then acknowledge(); record should be terminally acknowledged
			ack.renew();
			ack.renew(); // multiple RENEWs allowed
			ack.acknowledge();

			// Wait for consumer thread to process queued acks (RENEW, RENEW, ACCEPT)
			Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(isAcknowledgedInternal(ack)).isTrue());
			assertThat(getAcknowledgmentTypeInternal(ack)).isEqualTo(AcknowledgeType.ACCEPT);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldNotRedispatchRenewedRecordAndCommitTerminalAcknowledgment(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-renew-sent-test";
		String groupId = "share-container-renew-sent-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		// The callback reports offsets but not acknowledgment types, so count successful
		// commits of the record: one per RENEW and one for the terminal acknowledgment.
		AtomicInteger committed = new AtomicInteger();
		List<Exception> commitErrors = Collections.synchronizedList(new ArrayList<>());
		containerProps.setAcknowledgementCommitCallback((offsets, exception) -> {
			if (exception != null) {
				commitErrors.add(exception);
				return;
			}
			offsets.forEach((topicIdPartition, committedOffsets) -> {
				if (topic.equals(topicIdPartition.topic()) && topicIdPartition.partition() == 0
						&& committedOffsets.contains(0L)) {
					committed.incrementAndGet();
				}
			});
		});

		AtomicInteger invocations = new AtomicInteger();
		AtomicReference<ShareAcknowledgment> ackRef = new AtomicReference<>();
		CountDownLatch received = new CountDownLatch(1);
		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			invocations.incrementAndGet();
			ackRef.set(acknowledgment);
			received.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("renewSentTestContainer");
		container.start();
		try {
			assertThat(received.await(10, TimeUnit.SECONDS)).isTrue();
			ShareAcknowledgment ack = ackRef.get();

			ack.renew();
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> committed.get() == 1);
			ack.renew();
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> committed.get() == 2);
			ack.acknowledge();
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> committed.get() == 3);

			assertThat(commitErrors).isEmpty();
			assertThat(invocations.get()).isEqualTo(1);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldDispatchRedeliveryAfterRenewalOfExpiredLockFails(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-expired-renew-test";
		String groupId = "share-container-expired-renew-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		setShareGroupConfig(bootstrapServers, groupId, "share.record.lock.duration.ms", "15000");
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		AtomicInteger committed = new AtomicInteger();
		AtomicInteger commitErrors = new AtomicInteger();
		containerProps.setAcknowledgementCommitCallback((offsets, exception) -> {
			if (exception != null) {
				commitErrors.incrementAndGet();
			}
			else {
				committed.incrementAndGet();
			}
		});

		List<Short> deliveryCounts = Collections.synchronizedList(new ArrayList<>());
		List<ShareAcknowledgment> acknowledgments = Collections.synchronizedList(new ArrayList<>());
		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			deliveryCounts.add(record.deliveryCount().orElse((short) 0));
			acknowledgments.add(acknowledgment);
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("expiredRenewTestContainer");
		container.start();
		try {
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> acknowledgments.size() == 1);
			// Let the acquisition lock expire before renewing
			Thread.sleep(17000);
			acknowledgments.get(0).renew();
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> commitErrors.get() > 0);

			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> acknowledgments.size() == 2);
			assertThat(deliveryCounts.get(1)).isGreaterThan(deliveryCounts.get(0));

			// A late acknowledgment for the expired delivery is discarded; the new delivery is acknowledged
			acknowledgments.get(0).acknowledge();
			int committedBefore = committed.get();
			acknowledgments.get(1).acknowledge();
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> committed.get() > committedBefore);
			assertThat(acknowledgments).hasSize(2);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void explicitModeAutoRenewKeepsLockOfRecordProcessedLongerThanLockDuration(EmbeddedKafkaBroker broker)
			throws Exception {

		String topic = "share-container-auto-renew-long-test";
		String groupId = "share-container-auto-renew-long-group";
		String bootstrapServers = broker.getBrokersAsString();
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		setShareGroupConfig(bootstrapServers, groupId, "share.record.lock.duration.ms", "3000");
		produceTestRecords(bootstrapServers, topic, 1);

		AutoRenewProbe probe = new AutoRenewProbe(topic, value -> 8000);
		ShareKafkaMessageListenerContainer<String, String> container =
				probe.container(bootstrapServers, groupId, "autoRenewLongContainer");
		container.start();
		try {
			probe.awaitAccepted(0L, 30);
			Thread.sleep(2000);
			assertThat(probe.processed).containsExactly("value0/1");
			probe.assertEachRecordAcceptedOnceWithoutErrors(container);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void explicitModeAutoRenewProcessesBatchInOrderAndAcceptsEachRecord(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-auto-renew-batch-test";
		String groupId = "share-container-auto-renew-batch-group";
		String bootstrapServers = broker.getBrokersAsString();
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		setShareGroupConfig(bootstrapServers, groupId, "share.record.lock.duration.ms", "3000");
		produceTestRecords(bootstrapServers, topic, 3);

		AutoRenewProbe probe = new AutoRenewProbe(topic, value -> 4000);
		ShareKafkaMessageListenerContainer<String, String> container =
				probe.container(bootstrapServers, groupId, "autoRenewBatchContainer");
		container.start();
		try {
			probe.awaitAccepted(2L, 40);
			probe.awaitAccepted(1L, 1);
			probe.awaitAccepted(0L, 1);
			Thread.sleep(2000);
			assertThat(probe.processed).containsExactly("value0/1", "value1/1", "value2/1");
			probe.assertEachRecordAcceptedOnceWithoutErrors(container);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void explicitModeAutoRenewProcessesRecordProducedWhileRenewing(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-auto-renew-late-test";
		String groupId = "share-container-auto-renew-late-group";
		String bootstrapServers = broker.getBrokersAsString();
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		setShareGroupConfig(bootstrapServers, groupId, "share.record.lock.duration.ms", "3000");
		produceTestRecords(bootstrapServers, topic, 1);

		AutoRenewProbe probe = new AutoRenewProbe(topic, value -> "value0".equals(value) ? 10000 : 0);
		ShareKafkaMessageListenerContainer<String, String> container =
				probe.container(bootstrapServers, groupId, "autoRenewLateContainer");
		container.start();
		try {
			Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !probe.processed.isEmpty());
			// Produced while the first record is processed and its lock is renewed
			try (var producer = createProducer(bootstrapServers)) {
				producer.send(new ProducerRecord<>(topic, "key1", "value1")).get();
			}
			probe.awaitAccepted(1L, 40);
			probe.awaitAccepted(0L, 1);
			Thread.sleep(2000);
			assertThat(probe.processed).containsExactly("value0/1", "value1/1");
			probe.assertEachRecordAcceptedOnceWithoutErrors(container);
			assertThat(container.isRunning()).isTrue();
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldThrowWhenTerminalAcknowledgmentCalledTwice(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-double-terminal-test";
		String groupId = "share-container-double-terminal-group";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch processedLatch = new CountDownLatch(1);
		AtomicReference<ShareAcknowledgment> ackRef = new AtomicReference<>();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			ackRef.set(acknowledgment);
			processedLatch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("doubleTerminalTestContainer");
		container.start();

		try {
			assertThat(processedLatch.await(10, TimeUnit.SECONDS)).isTrue();
			ShareAcknowledgment ack = ackRef.get();
			assertThat(ack).isNotNull();

			ack.acknowledge();
			// Second terminal ack must throw
			assertThatIllegalStateException()
					.isThrownBy(() -> ack.acknowledge())
					.withMessageContaining("already been acknowledged");
		}
		finally {
			container.stop();
		}
	}

	private static void testBasicMessageListener(DefaultShareConsumerFactory<String, String> factory,
			String topic, String bootstrapServers, String groupId) throws Exception {

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		ContainerProperties containerProps = new ContainerProperties(topic);
		CountDownLatch latch = new CountDownLatch(1);

		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			assertThat(record).isNotNull();
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("basicListenerTest");
		container.start();

		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
		}
	}

	private static void testShareConsumerAwareListener(DefaultShareConsumerFactory<String, String> factory,
			String topic, String bootstrapServers, String groupId) throws Exception {

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		ContainerProperties containerProps = new ContainerProperties(topic);
		CountDownLatch latch = new CountDownLatch(1);
		AtomicReference<ShareConsumer<?, ?>> consumerRef = new AtomicReference<>();

		containerProps.setMessageListener(new AcknowledgingShareConsumerAwareMessageListener<String, String>() {
			@Override
			public void onShareRecord(ConsumerRecord<String, String> record,
					@Nullable ShareAcknowledgment acknowledgment, ShareConsumer<?, ?> consumer) {
				assertThat(record).isNotNull();
				assertThat(consumer).isNotNull();
				// In EXPLICIT mode (container-managed), acknowledgment is null — the container sends ACCEPT automatically
				assertThat(acknowledgment).isNull();
				consumerRef.set(consumer);
				latch.countDown();
			}
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("consumerAwareListenerTest");
		container.start();

		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(consumerRef.get()).isNotNull();
		}
		finally {
			container.stop();
		}
	}

	private static void testAckListenerInImplicitMode(DefaultShareConsumerFactory<String, String> factory,
			String topic, String bootstrapServers, String groupId) throws Exception {

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 1);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.IMPLICIT);
		CountDownLatch latch = new CountDownLatch(1);

		// In IMPLICIT mode the broker auto-accepts; acknowledgment is null since the container
		// never sets it up (there is no per-record ack control in this mode)
		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			assertThat(record).isNotNull();
			assertThat(consumer).isNotNull();
			assertThat(acknowledgment).isNull();
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("ackListenerImplicitTest");
		container.start();

		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
		}
	}

	// Utility methods
	private static Map<String, Object> createConsumerProps(String bootstrapServers, String groupId, boolean explicit) {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		if (explicit) {
			props.put(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit");
		}
		return props;
	}

	private static void produceTestRecords(String bootstrapServers, String topic, int count) throws Exception {
		try (var producer = createProducer(bootstrapServers)) {
			for (int i = 0; i < count; i++) {
				producer.send(new ProducerRecord<>(topic, "key" + i, "value" + i)).get();
			}
		}
	}

	private static KafkaProducer<String, String> createProducer(String bootstrapServers) {
		Map<String, Object> producerProps = new HashMap<>();
		producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		return new KafkaProducer<>(producerProps);
	}

	private static void setShareGroupConfig(String bootstrapServers, String groupId, String name, String value)
			throws Exception {

		Map<String, Object> adminProperties = new HashMap<>();
		adminProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		AlterConfigOp op = new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
		Map<ConfigResource, Collection<AlterConfigOp>> configs = Map.of(
				new ConfigResource(ConfigResource.Type.GROUP, groupId), List.of(op));
		try (Admin admin = Admin.create(adminProperties)) {
			admin.incrementalAlterConfigs(configs).all().get();
		}
	}

	private static void setShareAutoOffsetResetEarliest(String bootstrapServers, String groupId) throws Exception {
		Map<String, Object> adminProperties = new HashMap<>();
		adminProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
		ConfigEntry entry = new ConfigEntry("share.auto.offset.reset", "earliest");
		AlterConfigOp op = new AlterConfigOp(entry, AlterConfigOp.OpType.SET);
		Map<ConfigResource, Collection<AlterConfigOp>> configs = Map.of(
				new ConfigResource(ConfigResource.Type.GROUP, groupId), List.of(op));
		try (Admin admin = Admin.create(adminProperties)) {
			admin.incrementalAlterConfigs(configs).all().get();
		}
	}

	/**
	 * Helper method to access internal acknowledgment state for testing.
	 */
	private static boolean isAcknowledgedInternal(ShareAcknowledgment ack) {
		try {
			java.lang.reflect.Method method = ack.getClass().getDeclaredMethod("isAcknowledged");
			method.setAccessible(true);
			return (Boolean) method.invoke(ack);
		}
		catch (Exception e) {
			throw new RuntimeException("Failed to access internal acknowledgment state", e);
		}
	}

	/**
	 * Helper method to access internal acknowledgment type for testing.
	 */
	private static AcknowledgeType getAcknowledgmentTypeInternal(ShareAcknowledgment ack) {
		try {
			java.lang.reflect.Method method = ack.getClass().getDeclaredMethod("getAcknowledgmentType");
			method.setAccessible(true);
			return (AcknowledgeType) method.invoke(ack);
		}
		catch (Exception e) {
			throw new RuntimeException("Failed to access internal acknowledgment type", e);
		}
	}

	// ==================== Concurrency Integration Tests ====================

	@Test
	void shouldProcessRecordsWithMultipleConsumerThreads(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-concurrency-basic-test";
		String groupId = "share-container-concurrency-basic-group";
		String bootstrapServers = broker.getBrokersAsString();

		// Create topic with multiple partitions to allow better distribution
		broker.addTopics(topic);

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		// Produce more records than consumers to ensure distribution
		int numRecords = 30;
		int concurrency = 3;
		produceTestRecords(bootstrapServers, topic, numRecords);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		CountDownLatch latch = new CountDownLatch(numRecords);
		List<String> receivedValues = Collections.synchronizedList(new ArrayList<>());

		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			receivedValues.add(record.value());
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("concurrencyBasicTest");
		container.setConcurrency(concurrency);

		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS))
					.as("All %d records should be processed", numRecords)
					.isTrue();

			assertThat(receivedValues).hasSize(numRecords);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldAggregateMetricsFromMultipleConsumers(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-concurrency-metrics-test";
		String groupId = "share-container-concurrency-metrics-group";
		String bootstrapServers = broker.getBrokersAsString();

		broker.addTopics(topic);
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		int concurrency = 4;
		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			// Simple consumer
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("concurrencyMetricsTest");
		container.setConcurrency(concurrency);
		container.start();

		try {
			// Wait for all consumers to initialize and register metrics
			Awaitility.await()
					.atMost(10, TimeUnit.SECONDS)
					.untilAsserted(() -> {
						var metrics = container.metrics();
						assertThat(metrics)
								.as("Metrics should be available from all %d consumers", concurrency)
								.hasSize(concurrency);
					});

			var metrics = container.metrics();

			// Verify each consumer has a unique client ID
			assertThat(metrics.keySet())
					.as("Each consumer should have unique client ID")
					.hasSize(concurrency);

			// Verify client IDs follow the pattern: beanName-0, beanName-1, etc.
			for (String clientId : metrics.keySet()) {
				assertThat(clientId)
						.as("Client ID should contain bean name")
						.contains("concurrencyMetricsTest");
			}
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldHandleConcurrencyWithManualAcknowledgment(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-concurrency-explicit-test";
		String groupId = "share-container-concurrency-explicit-group";
		String bootstrapServers = broker.getBrokersAsString();

		broker.addTopics(topic);
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		int numRecords = 15;
		int concurrency = 3;
		produceTestRecords(bootstrapServers, topic, numRecords);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, true);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setShareAckMode(ContainerProperties.ShareAckMode.MANUAL);

		CountDownLatch latch = new CountDownLatch(numRecords);
		AtomicInteger acceptCount = new AtomicInteger();
		AtomicInteger rejectCount = new AtomicInteger();

		containerProps.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>) (
				record, acknowledgment, consumer) -> {
			// Reject every 5th record, accept others
			int recordNum = Integer.parseInt(record.value().substring(5)); // "value0" -> 0
			if (recordNum % 5 == 0) {
				acknowledgment.reject();
				rejectCount.incrementAndGet();
			}
			else {
				acknowledgment.acknowledge();
				acceptCount.incrementAndGet();
			}
			latch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("concurrencyExplicitTest");
		container.setConcurrency(concurrency);
		container.start();

		try {
			assertThat(latch.await(30, TimeUnit.SECONDS))
					.as("All records should be processed with explicit acknowledgment")
					.isTrue();

			assertThat(acceptCount.get() + rejectCount.get())
					.as("Total acknowledgments should equal number of records")
					.isEqualTo(numRecords);

			assertThat(rejectCount.get())
					.as("Expected number of rejections")
					.isEqualTo(3); // Records 0, 5, 10
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldStopAllConsumerThreadsGracefully(EmbeddedKafkaBroker broker) throws Exception {
		String topic = "share-container-concurrency-lifecycle-test";
		String groupId = "share-container-concurrency-lifecycle-group";
		String bootstrapServers = broker.getBrokersAsString();

		broker.addTopics(topic);
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		int concurrency = 5;
		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> factory = new DefaultShareConsumerFactory<>(consumerProps);

		ContainerProperties containerProps = new ContainerProperties(topic);
		AtomicInteger processedCount = new AtomicInteger();

		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			processedCount.incrementAndGet();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(factory, containerProps);
		container.setBeanName("concurrencyLifecycleTest");
		container.setConcurrency(concurrency);

		// Verify initial state
		assertThat(container.isRunning()).isFalse();
		assertThat(container.metrics()).isEmpty();

		// Start container
		container.start();
		assertThat(container.isRunning()).isTrue();

		// Wait for consumers to initialize
		Awaitility.await()
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(container.metrics()).hasSize(concurrency));

		// Produce some records
		produceTestRecords(bootstrapServers, topic, 10);

		// Give some time for processing
		Awaitility.await()
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(processedCount.get()).isGreaterThan(0));

		int processedBeforeStop = processedCount.get();

		// Stop the container
		container.stop();
		assertThat(container.isRunning()).isFalse();

		// Verify metrics are cleared after stop
		Awaitility.await()
				.atMost(5, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(container.metrics()).isEmpty());

		// Verify container can be restarted
		container.start();
		assertThat(container.isRunning()).isTrue();

		// Verify consumers are recreated
		Awaitility.await()
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(container.metrics()).hasSize(concurrency));

		// Produce more records
		produceTestRecords(bootstrapServers, topic, 5);

		// Verify processing continues after restart
		Awaitility.await()
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(processedCount.get()).isGreaterThan(processedBeforeStop));

		// Final stop
		container.stop();
		assertThat(container.isRunning()).isFalse();
	}

	@Test
	void shouldSupportAsyncCommits(EmbeddedKafkaBroker broker) throws Exception {
		final String topic = "share-container-async-commit-test";
		final String groupId = "asyncCommitGroup";
		String bootstrapServers = broker.getBrokersAsString();

		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);
		produceTestRecords(bootstrapServers, topic, 5);

		Map<String, Object> consumerProps = createConsumerProps(bootstrapServers, groupId, false);
		DefaultShareConsumerFactory<String, String> consumerFactory =
				new DefaultShareConsumerFactory<>(consumerProps);

		// Phase 1: consume all 5 records with async commits
		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setSyncShareCommits(false);

		CountDownLatch consumeLatch = new CountDownLatch(5);
		containerProps.setMessageListener((MessageListener<String, String>) record -> {
			consumeLatch.countDown();
		});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(consumerFactory, containerProps);
		container.setBeanName("asyncCommitTestContainer");
		container.start();

		Awaitility.await()
				.atMost(10, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(consumeLatch.getCount()).isZero());

		container.stop();

		// Phase 2: restart with the same groupId and verify no redelivery
		AtomicInteger redeliveryCount = new AtomicInteger(0);
		ContainerProperties restartProps = new ContainerProperties(topic);
		restartProps.setSyncShareCommits(false);
		restartProps.setMessageListener((MessageListener<String, String>) record -> {
			redeliveryCount.incrementAndGet();
		});

		ShareKafkaMessageListenerContainer<String, String> restartContainer =
				new ShareKafkaMessageListenerContainer<>(consumerFactory, restartProps);
		restartContainer.setBeanName("asyncCommitRestartContainer");
		restartContainer.start();

		// Verify no redelivery occurs over a sustained period
		Awaitility.await()
				.during(3, TimeUnit.SECONDS)
				.atMost(5, TimeUnit.SECONDS)
				.untilAsserted(() -> assertThat(redeliveryCount.get()).isZero());

		restartContainer.stop();
	}

	@Test
	void shouldInvokeAcknowledgementCommitCallbackOnAsyncCommit(EmbeddedKafkaBroker broker) throws Exception {
		final String topic = "share-container-async-callback-test";
		final String groupId = "asyncCallbackGroup";
		String bootstrapServers = broker.getBrokersAsString();

		produceTestRecords(bootstrapServers, topic, 3);
		setShareAutoOffsetResetEarliest(bootstrapServers, groupId);

		var consumerProps = new HashMap<String, Object>();
		consumerProps.put("bootstrap.servers", bootstrapServers);
		consumerProps.put("key.deserializer", StringDeserializer.class);
		consumerProps.put("value.deserializer", StringDeserializer.class);
		consumerProps.put("group.id", groupId);

		DefaultShareConsumerFactory<String, String> consumerFactory = new DefaultShareConsumerFactory<>(consumerProps);

		CountDownLatch messageLatch = new CountDownLatch(3);
		CountDownLatch callbackLatch = new CountDownLatch(1);
		AtomicReference<Exception> callbackError = new AtomicReference<>();

		ContainerProperties containerProps = new ContainerProperties(topic);
		containerProps.setSyncShareCommits(false);
		containerProps.setAcknowledgementCommitCallback((offsets, exception) -> {
			if (exception != null) {
				callbackError.set(exception);
			}
			callbackLatch.countDown();
		});
		containerProps.setMessageListener((MessageListener<String, String>) record -> messageLatch.countDown());

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(consumerFactory, containerProps);
		container.setBeanName("asyncCallbackTestContainer");
		container.start();

		assertThat(messageLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(callbackLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(callbackError.get()).isNull();

		container.stop();
	}

	/**
	 * A share container with automatic lock renewal whose listener sleeps for a time chosen per
	 * record value, recording processed records (value/delivery count) and commit errors. The
	 * consumer is a spy that records each ACCEPT; since nothing is acknowledged for a record after
	 * its ACCEPT, a successful commit of the record's offset after the ACCEPT shows that the ACCEPT
	 * was committed.
	 */
	private static final class AutoRenewProbe {

		private final String topic;

		private final ToLongFunction<String> processingMillis;

		private final List<String> processed = Collections.synchronizedList(new ArrayList<>());

		private final List<Exception> commitErrors = Collections.synchronizedList(new ArrayList<>());

		private final Map<Long, Long> completedAt = new ConcurrentHashMap<>();

		private final Map<Long, Long> acceptedAt = new ConcurrentHashMap<>();

		private final Map<Long, Integer> accepts = new ConcurrentHashMap<>();

		private final Map<Long, Long> lastCommittedAt = new ConcurrentHashMap<>();

		AutoRenewProbe(String topic, ToLongFunction<String> processingMillis) {
			this.topic = topic;
			this.processingMillis = processingMillis;
		}

		@SuppressWarnings("unchecked")
		ShareKafkaMessageListenerContainer<String, String> container(String bootstrapServers, String groupId,
				String beanName) {

			ContainerProperties containerProps = new ContainerProperties(this.topic);
			containerProps.setShareAckMode(ContainerProperties.ShareAckMode.EXPLICIT);
			containerProps.setShareAutoRenewLocks(true);
			// Aligned with the 3 second record lock of the share group
			containerProps.setShareAcknowledgmentTimeout(Duration.ofSeconds(3));
			containerProps.setAcknowledgementCommitCallback((offsets, exception) -> {
				if (exception != null) {
					this.commitErrors.add(exception);
					return;
				}
				long now = System.nanoTime();
				offsets.forEach((topicIdPartition, committedOffsets) -> {
					if (this.topic.equals(topicIdPartition.topic())) {
						committedOffsets.forEach(offset -> this.lastCommittedAt.put(offset, now));
					}
				});
			});
			containerProps.setMessageListener((MessageListener<String, String>) record -> {
				this.processed.add(record.value() + "/" + record.deliveryCount().orElse((short) 0));
				try {
					Thread.sleep(this.processingMillis.applyAsLong(record.value()));
				}
				catch (InterruptedException ex) {
					Thread.currentThread().interrupt();
				}
				this.completedAt.put(record.offset(), System.nanoTime());
			});
			DefaultShareConsumerFactory<String, String> factory =
					spy(new DefaultShareConsumerFactory<>(createConsumerProps(bootstrapServers, groupId, true)));
			willAnswer(invocation -> {
				ShareConsumer<String, String> consumer = spy((ShareConsumer<String, String>) invocation.callRealMethod());
				willAnswer(acknowledge -> {
					Object result = acknowledge.callRealMethod();
					if (acknowledge.getArgument(1) == AcknowledgeType.ACCEPT) {
						long offset = acknowledge.<ConsumerRecord<String, String>>getArgument(0).offset();
						this.acceptedAt.put(offset, System.nanoTime());
						this.accepts.merge(offset, 1, Integer::sum);
					}
					return result;
				}).given(consumer).acknowledge(ArgumentMatchers.<ConsumerRecord<String, String>>any(),
						ArgumentMatchers.any(AcknowledgeType.class));
				return consumer;
			}).given(factory).createShareConsumer(ArgumentMatchers.any(), ArgumentMatchers.any(),
					ArgumentMatchers.any());
			ShareKafkaMessageListenerContainer<String, String> container =
					new ShareKafkaMessageListenerContainer<>(factory, containerProps);
			container.setBeanName(beanName);
			return container;
		}

		void awaitAccepted(long offset, int timeoutSeconds) {
			Awaitility.await().atMost(timeoutSeconds, TimeUnit.SECONDS).untilAsserted(() -> {
				Long completed = this.completedAt.get(offset);
				assertThat(completed).as("offset %d processed", offset).isNotNull();
				Long accepted = this.acceptedAt.get(offset);
				assertThat(accepted).as("offset %d accepted after processing", offset).isNotNull()
						.isGreaterThan(completed);
				assertThat(this.lastCommittedAt.get(offset)).as("ACCEPT of offset %d committed", offset)
						.isNotNull()
						.isGreaterThan(accepted);
			});
		}

		void assertEachRecordAcceptedOnceWithoutErrors(ShareKafkaMessageListenerContainer<String, String> container) {
			assertThat(this.accepts.values()).allMatch(count -> count == 1);
			assertThat(this.commitErrors).isEmpty();
			assertThat(container.isInExpectedState()).isTrue();
		}

	}

	public static class FailOnBadDeserializer implements Deserializer<String> {

		@Override
		public String deserialize(String topic, byte[] data) {
			String value = new String(data, StandardCharsets.UTF_8);
			if ("bad".equals(value)) {
				throw new IllegalArgumentException("cannot deserialize " + value);
			}
			return value;
		}

	}

}
