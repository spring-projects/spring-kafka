/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener.adapter;

import java.math.BigInteger;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.listener.KafkaConsumerBackoffManager;
import org.springframework.kafka.listener.TimestampedException;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;


/**
 * @author Tomaz Fernandes
 * @author Soby Chacko
 * @author Manoel Angelo
 * @since 2.7
 */
@ExtendWith(MockitoExtension.class)
class KafkaBackoffAwareMessageListenerAdapterTests {

	@Mock
	private AcknowledgingConsumerAwareMessageListener<Object, Object> delegate;

	@Mock
	private Acknowledgment ack;

	@Mock
	private ConsumerRecord<Object, Object> data;

	@Mock
	private Consumer<?, ?> consumer;

	@Mock
	private Headers headers;

	@Mock
	private Header header;

	@Captor
	private ArgumentCaptor<Long> timestampCaptor;

	@Mock
	private KafkaConsumerBackoffManager kafkaConsumerBackoffManager;

	private final KafkaConsumerBackoffManager.Context context = mock(KafkaConsumerBackoffManager.Context.class);

	private final Clock clock = Clock.fixed(Instant.EPOCH, ZoneId.systemDefault());

	private final long originalTimestamp = Instant.now(this.clock).toEpochMilli();

	private final byte[] originalTimestampBytes = BigInteger.valueOf(originalTimestamp).toByteArray();

	private final String testTopic = "testTopic";

	private final int testPartition = 0;

	private final TopicPartition topicPartition = new TopicPartition(testTopic, testPartition);

	private final String listenerId = "testListenerId";

	@Test
	void shouldJustDelegateIfNoBackoffHeaderPresent() {

		// setup
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(null);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		backoffAwareMessageListenerAdapter.onMessage(data, ack, consumer);

		then(delegate)
				.should(times(1))
				.onMessage(data, ack, consumer);
	}

	private void setupCallBackOffManager() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP))
				.willReturn(header);

		given(header.value())
				.willReturn(originalTimestampBytes);
		given(data.topic()).willReturn(testTopic);
		given(data.partition()).willReturn(testPartition);
	}

	@Test
	void shouldCallBackoffManagerIfBackoffHeaderIsPresentAndFirstMethodIsCalled() {

		// given
		setupCallBackOffManager();

		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, null))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		// when
		backoffAwareMessageListenerAdapter.onMessage(data);

		// then
		then(kafkaConsumerBackoffManager).should(times(1))
				.createContext(timestampCaptor.capture(), eq(listenerId), eq(topicPartition), isNull());
		assertThat(timestampCaptor.getValue()).isEqualTo(originalTimestamp);
		then(kafkaConsumerBackoffManager).should(times(1))
				.backOffIfNecessary(context);

		then(delegate).should(times(1)).onMessage(eq(data), any(), isNull());
	}

	@Test
	void shouldWrapExceptionInTimestampedException() {

		// given
		setupCallBackOffManager();

		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, null))
				.willReturn(context);
		RuntimeException thrownException = new RuntimeException();
		willThrow(thrownException).given(delegate).onMessage(eq(data), any(), isNull());

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		// when
		assertThatThrownBy(() -> backoffAwareMessageListenerAdapter.onMessage(data))
				.isExactlyInstanceOf(TimestampedException.class).cause().isEqualTo(thrownException);

		// then
		then(kafkaConsumerBackoffManager).should(times(1))
				.createContext(timestampCaptor.capture(), eq(listenerId), eq(topicPartition), isNull());
		assertThat(timestampCaptor.getValue()).isEqualTo(originalTimestamp);
		then(kafkaConsumerBackoffManager).should(times(1))
				.backOffIfNecessary(context);

		then(delegate).should(times(1)).onMessage(eq(data), any(), isNull());
	}

	@Test
	void shouldCallBackoffManagerIfBackoffHeaderIsPresentAndSecondMethodIsCalled() {

		// given
		setupCallBackOffManager();

		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, null))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		// when
		backoffAwareMessageListenerAdapter.onMessage(data, ack);

		// then
		then(kafkaConsumerBackoffManager).should(times(1))
				.createContext(timestampCaptor.capture(), eq(listenerId), eq(topicPartition), isNull());
		assertThat(timestampCaptor.getValue()).isEqualTo(originalTimestamp);
		then(kafkaConsumerBackoffManager).should(times(1))
				.backOffIfNecessary(context);

		then(delegate).should(times(1)).onMessage(data, ack, null);
	}

	@Test
	void shouldCallBackoffManagerIfBackoffHeaderIsPresentAndThirdMethodIsCalled() {

		// given
		setupCallBackOffManager();
		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, consumer))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		// when
		backoffAwareMessageListenerAdapter.onMessage(data, consumer);

		// then
		then(kafkaConsumerBackoffManager).should(times(1))
				.createContext(timestampCaptor.capture(), eq(listenerId), eq(topicPartition), eq(consumer));
		assertThat(timestampCaptor.getValue()).isEqualTo(originalTimestamp);
		then(kafkaConsumerBackoffManager).should(times(1))
				.backOffIfNecessary(context);

		then(delegate).should(times(1)).onMessage(eq(data), any(), eq(consumer));
	}

	@Test
	void shouldCallBackoffManagerIfBackoffHeaderIsPresentAndFourthMethodIsCalled() {

		// setup
		setupCallBackOffManager();
		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, consumer))
				.willReturn(context);


		// given
		KafkaBackoffAwareMessageListenerAdapter<Object, Object> backoffAwareMessageListenerAdapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		backoffAwareMessageListenerAdapter.onMessage(data, ack, consumer);

		// then
		then(kafkaConsumerBackoffManager).should(times(1))
				.createContext(timestampCaptor.capture(), eq(listenerId), eq(topicPartition), eq(consumer));
		assertThat(timestampCaptor.getValue()).isEqualTo(originalTimestamp);
		then(kafkaConsumerBackoffManager).should(times(1))
				.backOffIfNecessary(context);

		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldIgnoreBackoffHeaderWhenTimestampImpliesExcessivePause() {
		// given - Long.MAX_VALUE as the backoff. This implies a pause of ~292M years
		byte[] poisonBytes = BigInteger.valueOf(Long.MAX_VALUE).toByteArray();
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP))
				.willReturn(header);
		given(header.value()).willReturn(poisonBytes);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		// when
		adapter.onMessage(data, ack, consumer);

		// then - backoff manager is never consulted, delegate still gets the record
		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldIgnoreBackoffHeaderLongerThanOneDayByDefault() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(timestampBytes(Duration.ofDays(2)));

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldHonorBackoffHeaderWithinMaxConfiguredBackOff() {
		byte[] twoDaysAhead = timestampBytes(Duration.ofDays(2));
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(twoDaysAhead);
		given(data.topic()).willReturn(testTopic);
		given(data.partition()).willReturn(testPartition);
		long dueTimestamp = new BigInteger(twoDaysAhead).longValue();
		given(kafkaConsumerBackoffManager.createContext(dueTimestamp, listenerId, topicPartition, consumer))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setMaxConfiguredBackOff(Duration.ofDays(2));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).should(times(1)).backOffIfNecessary(context);
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldIgnoreBackoffHeaderBeyondMaxConfiguredBackOff() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(timestampBytes(Duration.ofDays(2).plusMinutes(2)));

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setMaxConfiguredBackOff(Duration.ofDays(2));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldKeepDefaultLimitWhenMaxConfiguredBackOffIsShorter() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(timestampBytes(Duration.ofDays(2)));

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setMaxConfiguredBackOff(Duration.ofMinutes(5));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldHonorBackoffHeaderWhenMaxConfiguredBackOffIsVeryLarge() {
		byte[] oneYearAhead = timestampBytes(Duration.ofDays(365));
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(oneYearAhead);
		given(data.topic()).willReturn(testTopic);
		given(data.partition()).willReturn(testPartition);
		long dueTimestamp = new BigInteger(oneYearAhead).longValue();
		given(kafkaConsumerBackoffManager.createContext(dueTimestamp, listenerId, topicPartition, consumer))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setMaxConfiguredBackOff(Duration.ofMillis(Long.MAX_VALUE));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).should(times(1)).backOffIfNecessary(context);
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldRejectNegativeMaxConfiguredBackOff() {
		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		assertThatThrownBy(() -> adapter.setMaxConfiguredBackOff(Duration.ofMillis(-1)))
				.isInstanceOf(IllegalArgumentException.class);
	}

	private byte[] timestampBytes(Duration fromNow) {
		return BigInteger.valueOf(originalTimestamp + fromNow.toMillis()).toByteArray();
	}

	@Test
	void shouldIgnoreBackoffHeaderWhenValueIsEmpty() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(new byte[0]);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldIgnoreBackoffHeaderWhenValueIsOversized() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(header);
		given(header.value()).willReturn(new byte[Long.BYTES + 1]);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldBackOffUntilInitialDelayElapsedWhenNoBackoffHeader() {
		long recordTimestamp = originalTimestamp + 1000;
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(null);
		given(data.timestamp()).willReturn(recordTimestamp);
		given(data.topic()).willReturn(testTopic);
		given(data.partition()).willReturn(testPartition);
		given(kafkaConsumerBackoffManager.createContext(recordTimestamp + 60_000, listenerId, topicPartition,
				consumer)).willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setInitialDelay(Duration.ofMinutes(1));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).should(times(1)).backOffIfNecessary(context);
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldPreferBackoffHeaderOverInitialDelay() {
		setupCallBackOffManager();
		given(kafkaConsumerBackoffManager.createContext(originalTimestamp, listenerId, topicPartition, consumer))
				.willReturn(context);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setInitialDelay(Duration.ofMinutes(1));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).should(times(1)).backOffIfNecessary(context);
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldNotApplyInitialDelayWhenRecordHasNoTimestamp() {
		given(data.headers()).willReturn(headers);
		given(headers.lastHeader(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP)).willReturn(null);
		given(data.timestamp()).willReturn(ConsumerRecord.NO_TIMESTAMP);

		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);
		adapter.setInitialDelay(Duration.ofMinutes(1));

		adapter.onMessage(data, ack, consumer);

		then(kafkaConsumerBackoffManager).shouldHaveNoInteractions();
		then(delegate).should(times(1)).onMessage(data, ack, consumer);
	}

	@Test
	void shouldRejectNegativeInitialDelay() {
		KafkaBackoffAwareMessageListenerAdapter<Object, Object> adapter =
				new KafkaBackoffAwareMessageListenerAdapter<>(delegate, kafkaConsumerBackoffManager, listenerId, clock);

		assertThatThrownBy(() -> adapter.setInitialDelay(Duration.ofMillis(-1)))
				.isInstanceOf(IllegalArgumentException.class);
	}
}
