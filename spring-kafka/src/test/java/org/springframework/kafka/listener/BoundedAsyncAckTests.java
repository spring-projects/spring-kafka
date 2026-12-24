/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.event.ConsumerPausedEvent;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

/**
 * Tests for bounded cross-poll acknowledgments.
 *
 * @author Jaewook Kim
 */
@EmbeddedKafka(partitions = 1, topics = { "boundedMANUAL", "boundedMANUAL_IMMEDIATE", "boundedDefault", "boundedStop",
		"boundedSeek", "boundedPrefix" })
class BoundedAsyncAckTests {

	@ParameterizedTest
	@ValueSource(strings = { "MANUAL", "MANUAL_IMMEDIATE" })
	void laterPollCanFinishWhileEarlierRecordHoldsTheCommit(String mode) throws Exception {
		try (var scenario = new Scenario("bounded" + mode, AckMode.valueOf(mode), 2)) {
			scenario.send("A");
			var a = scenario.next();
			scenario.send("B");
			scenario.next().acknowledge();
			scenario.send("C");
			assertThat(scenario.paused.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(scenario.deliveries.poll(250, TimeUnit.MILLISECONDS)).isNull();
			assertThat(scenario.committed()).isLessThanOrEqualTo(0);
			var partition = new TopicPartition(scenario.topic, 0);
			scenario.container.pausePartition(partition);
			scenario.container.pause();
			a.acknowledge();
			await().until(() -> scenario.committed() == 2);
			assertThat(scenario.container.isContainerPaused()).isTrue();
			scenario.container.resume();
			await().until(() -> !scenario.container.isContainerPaused());
			assertThat(scenario.deliveries.poll(250, TimeUnit.MILLISECONDS)).isNull();
			scenario.container.resumePartition(partition);
			scenario.next().acknowledge();
			await().until(() -> scenario.committed() == 3);
		}
	}

	@Test
	void resumeAsSoonAsTheCommittedPrefixMakesRoomForAFullPoll() throws Exception {
		try (var scenario = new Scenario("boundedPrefix", AckMode.MANUAL, 3, null, 2)) {
			scenario.send("A");
			var a = scenario.next();
			scenario.send("B");
			var b = scenario.next();
			assertThat(scenario.paused.await(10, TimeUnit.SECONDS)).isTrue();
			scenario.send("C");
			assertThat(scenario.deliveries).isEmpty();
			a.acknowledge();
			var c = scenario.next();
			assertThat(scenario.committed()).isEqualTo(1);
			c.acknowledge();
			b.acknowledge();
			await().until(() -> scenario.committed() == 3);
		}
	}

	@Test
	void defaultStillWaitsForPreviousPoll() throws Exception {
		try (var scenario = new Scenario("boundedDefault", AckMode.MANUAL, 0)) {
			scenario.send("A");
			var a = scenario.next();
			assertThat(scenario.paused.await(10, TimeUnit.SECONDS)).isTrue();
			scenario.send("B");
			assertThat(scenario.deliveries.poll(250, TimeUnit.MILLISECONDS)).isNull();
			a.acknowledge();
			scenario.next().acknowledge();
			await().until(() -> scenario.committed() == 2);
		}
	}

	@Test
	void stopReplaysTheGapAndIgnoresOldAcknowledgments() throws Exception {
		try (var scenario = new Scenario("boundedStop", AckMode.MANUAL, 3)) {
			scenario.send("warmup");
			scenario.next().acknowledge();
			await().until(() -> scenario.committed() == 1);
			scenario.send("A");
			var obsolete = scenario.next();
			scenario.send("B");
			scenario.next().acknowledge();
			scenario.container.stop();
			assertThat(scenario.committed()).isEqualTo(1);
			scenario.container.start();
			var replay = scenario.next();
			scenario.next().acknowledge();
			obsolete.acknowledge();
			assertThat(scenario.committed()).isEqualTo(1);
			replay.acknowledge();
			await().until(() -> scenario.committed() == 3);
		}
	}

	@Test
	void aListenerSeekReplacesTheOutstandingDelivery() throws Exception {
		var rejected = new CountDownLatch(1);
		BlockingQueue<Acknowledgment> deliveries = new LinkedBlockingQueue<>();
		class SeekingListener implements AcknowledgingMessageListener<Integer, String>, ConsumerSeekAware {

			private final AtomicReference<ConsumerSeekCallback> callback = new AtomicReference<>();

			@Override
			public void registerSeekCallback(ConsumerSeekCallback seekCallback) {
				this.callback.set(seekCallback);
			}

			@Override
			public void onMessage(ConsumerRecord<Integer, String> record,
					Acknowledgment ack) {

				if (rejected.getCount() > 0) {
					assertThatIllegalStateException().isThrownBy(() -> ack.nack(Duration.ZERO))
							.withMessageContaining("nack");
					rejected.countDown();
					this.callback.get().seek(record.topic(), record.partition(), record.offset());
				}
				deliveries.add(ack);
			}

		}

		try (var scenario = new Scenario("boundedSeek", AckMode.MANUAL, 2, new SeekingListener(), 1, null)) {
			scenario.send("A");
			assertThat(rejected.await(10, TimeUnit.SECONDS)).isTrue();
			var obsolete = deliveries.poll(10, TimeUnit.SECONDS);
			var replay = deliveries.poll(10, TimeUnit.SECONDS);
			assertThat(replay).isNotNull();
			obsolete.acknowledge();
			scenario.send("B");
			deliveries.poll(10, TimeUnit.SECONDS).acknowledge();
			assertThat(scenario.committed()).isLessThanOrEqualTo(0);
			replay.acknowledge();
			await().until(() -> scenario.committed() == 2);
		}
	}

	@Test
	void aForwardSeekKeepsTheDeliveriesThatWereAlreadyFetched() throws Exception {
		BlockingQueue<String> values = new LinkedBlockingQueue<>();
		BlockingQueue<Acknowledgment> deliveries = new LinkedBlockingQueue<>();
		class SkippingListener implements AcknowledgingMessageListener<Integer, String>, ConsumerSeekAware {

			private final AtomicReference<ConsumerSeekCallback> callback = new AtomicReference<>();

			@Override
			public void registerSeekCallback(ConsumerSeekCallback seekCallback) {
				this.callback.set(seekCallback);
			}

			@Override
			public void onMessage(ConsumerRecord<Integer, String> record,
					Acknowledgment ack) {

				if (record.offset() == 0) {
					// skip C, which has not been fetched yet
					this.callback.get().seek(record.topic(), record.partition(), 3);
				}
				values.add(record.value());
				deliveries.add(ack);
			}

		}

		var topic = "boundedForward";
		var broker = EmbeddedKafkaCondition.getBroker();
		broker.addTopics(new NewTopic(topic, 1, (short) 1));
		var producer = new KafkaTemplate<Integer, String>(
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker)));
		try {
			for (String value : new String[] { "A", "B", "C", "D" }) {
				producer.send(topic, value).get(10, TimeUnit.SECONDS);
			}
		}
		finally {
			producer.destroy();
		}
		try (var scenario = new Scenario(topic, AckMode.MANUAL, 4, new SkippingListener(), 2, null)) {
			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("A");
			// B was fetched with A and is still delivered after the seek
			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("B");
			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("D");
			var a = deliveries.poll(10, TimeUnit.SECONDS);
			var b = deliveries.poll(10, TimeUnit.SECONDS);
			var d = deliveries.poll(10, TimeUnit.SECONDS);
			d.acknowledge();
			b.acknowledge();
			assertThat(scenario.committed()).isLessThanOrEqualTo(0);
			a.acknowledge();
			await().until(() -> scenario.committed() == 4);
			scenario.send("E");
			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("E");
			deliveries.poll(10, TimeUnit.SECONDS).acknowledge();
			await().until(() -> scenario.committed() == 5);
			assertThat(values).isEmpty();
		}
	}

	@ParameterizedTest
	@ValueSource(ints = { 2, 4 })
	void aSeekingErrorHandlerRedeliversWithoutStrandingTheRestOfThePoll(int limit) throws Exception {
		var failed = new AtomicBoolean();
		BlockingQueue<String> values = new LinkedBlockingQueue<>();
		AcknowledgingMessageListener<Integer, String> listener = (record, ack) -> {
			if (failed.compareAndSet(false, true)) {
				throw new IllegalStateException("fail the first delivery");
			}
			values.add(record.value());
			ack.acknowledge();
		};
		var topic = "boundedRetry" + limit;
		var broker = EmbeddedKafkaCondition.getBroker();
		broker.addTopics(new NewTopic(topic, 1, (short) 1));
		var producer = new KafkaTemplate<Integer, String>(
				new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker)));
		try {
			// both records are available to the first poll
			producer.send(topic, "A").get(10, TimeUnit.SECONDS);
			producer.send(topic, "B").get(10, TimeUnit.SECONDS);
		}
		finally {
			producer.destroy();
		}
		try (var scenario = new Scenario(topic, AckMode.MANUAL, limit, listener, 2,
				new DefaultErrorHandler(new FixedBackOff(0L, 2L)))) {

			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("A");
			assertThat(values.poll(20, TimeUnit.SECONDS)).isEqualTo("B");
			await().until(() -> scenario.committed() == 2);
			assertThat(values).isEmpty();
		}
	}

	private static final class Scenario implements AutoCloseable {

		private final EmbeddedKafkaBroker broker = EmbeddedKafkaCondition.getBroker();

		private final BlockingQueue<Acknowledgment> deliveries = new LinkedBlockingQueue<>();

		private final CountDownLatch paused = new CountDownLatch(1);

		private final String topic;

		private final KafkaTemplate<Integer, String> producer =
				new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(this.broker)));

		private final KafkaMessageListenerContainer<Integer, String> container;

		Scenario(String topic, AckMode mode, int limit) {
			this(topic, mode, limit, null);
		}

		Scenario(String topic, AckMode mode, int limit, AcknowledgingMessageListener<Integer, String> listener) {
			this(topic, mode, limit, listener, 1);
		}

		Scenario(String topic, AckMode mode, int limit, AcknowledgingMessageListener<Integer, String> listener,
				int maxPollRecords) {

			this(topic, mode, limit, listener, maxPollRecords, new CommonContainerStoppingErrorHandler());
		}

		Scenario(String topic, AckMode mode, int limit, AcknowledgingMessageListener<Integer, String> listener,
				int maxPollRecords, @Nullable CommonErrorHandler errorHandler) {

			this.topic = topic;
			var properties = new ContainerProperties(topic);
			properties.setAckMode(mode);
			properties.setAsyncAcks(true);
			if (limit > 0) {
				properties.setAsyncAcksMaxInFlight(limit);
			}
			properties.setPollTimeout(50);
			properties.setPollTimeoutWhilePaused(Duration.ofMillis(50));
			AcknowledgingMessageListener<Integer, String> target = listener == null
					? (record, ack) -> this.deliveries.add(ack) : listener;
			properties.setMessageListener(target);
			var config = KafkaTestUtils.consumerProps(this.broker, topic, false);
			properties.getKafkaConsumerProperties().setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
					Integer.toString(maxPollRecords));
			this.container = new KafkaMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(config), properties);
			this.container.setApplicationEventPublisher(event -> {
				if (event instanceof ConsumerPausedEvent) {
					this.paused.countDown();
				}
			});
			if (errorHandler != null) {
				this.container.setCommonErrorHandler(errorHandler);
			}
			this.container.start();
		}

		void send(String value) throws Exception {
			this.producer.send(this.topic, value).get(10, TimeUnit.SECONDS);
		}

		Acknowledgment next() throws Exception {
			Acknowledgment ack = this.deliveries.poll(20, TimeUnit.SECONDS);
			assertThat(ack).isNotNull();
			return ack;
		}

		long committed() throws Exception {
			OffsetAndMetadata offset = KafkaTestUtils.getCurrentOffset(
					this.broker.getBrokersAsString(), this.topic, this.topic, 0);
			return offset == null ? -1 : offset.offset();
		}

		@Override
		public void close() {
			this.container.stop();
			this.producer.destroy();
		}

	}

}
