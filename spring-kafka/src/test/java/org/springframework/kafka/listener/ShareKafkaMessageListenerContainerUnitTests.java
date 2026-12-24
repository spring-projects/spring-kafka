/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.AcknowledgementCommitCallback;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.log.LogAccessor;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.kafka.config.KafkaListenerEndpoint;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.core.ShareConsumerFactory;
import org.springframework.kafka.event.ConsumerFailedToStartEvent;
import org.springframework.kafka.event.ConsumerStartedEvent;
import org.springframework.kafka.event.ConsumerStartingEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent.Reason;
import org.springframework.kafka.event.ShareConsumerStoppingEvent;
import org.springframework.kafka.listener.ContainerProperties.ShareAckMode;
import org.springframework.kafka.support.ShareAcknowledgment;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link ShareKafkaMessageListenerContainer}.
 * These tests focus on configuration validation and setup logic.
 * Message processing, acknowledgment behavior, and error handling are covered
 * by integration tests in {@link ShareKafkaMessageListenerContainerIntegrationTests}.
 *
 * @author Soby Chacko
 * @author Maxwell Balla
 * @author Kumar Gaurav
 * @author OhKyu Chan
 * @author Burak Kalayci
 * @author Jiyeon Kim
 * @author Minju Kim
 * @author Tanishq Choudhary
 * @author Karan Kumar Ratra
 * @author Yingzi Zhang
 *
 * @since 4.0
 */
@ExtendWith(MockitoExtension.class)
public class ShareKafkaMessageListenerContainerUnitTests {

	@Mock
	private ShareConsumerFactory<String, String> shareConsumerFactory;

	@Mock
	private MessageListener<String, String> messageListener;

	@Mock
	private AcknowledgingShareConsumerAwareMessageListener<String, String> ackListener;

	@Test
	void shouldDefaultToExplicitAckMode() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().getShareAckMode()).isEqualTo(ShareAckMode.EXPLICIT);
	}

	@Test
	void shouldConfigureImplicitAckMode() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.IMPLICIT);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().getShareAckMode()).isEqualTo(ShareAckMode.IMPLICIT);
	}

	@Test
	void shouldConfigureManualAckMode() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener(ackListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().getShareAckMode()).isEqualTo(ShareAckMode.MANUAL);
	}

	@Test
	void shouldFailWhenManualAckModeUsedWithNonAcknowledgingListener() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(container::start)
				.withMessageContaining("ShareAckMode.MANUAL requires an AcknowledgingShareConsumerAwareMessageListener");
	}

	@Test
	void shouldNotFailWhenManualAckModeUsedWithAcknowledgingListener() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener(ackListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().getShareAckMode()).isEqualTo(ShareAckMode.MANUAL);
	}

	@Test
	@SuppressWarnings("deprecation")
	void deprecatedSetExplicitShareAcknowledgmentShouldDelegateToShareAckMode() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");

		containerProperties.setExplicitShareAcknowledgment(true);
		assertThat(containerProperties.getShareAckMode()).isEqualTo(ShareAckMode.MANUAL);
		assertThat(containerProperties.isExplicitShareAcknowledgment()).isTrue();

		containerProperties.setExplicitShareAcknowledgment(false);
		assertThat(containerProperties.getShareAckMode()).isEqualTo(ShareAckMode.EXPLICIT); // false maps to EXPLICIT (container-managed), not IMPLICIT
		assertThat(containerProperties.isExplicitShareAcknowledgment()).isFalse();
	}

	@Test
	void shouldRejectInvalidConcurrency() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThatExceptionOfType(IllegalArgumentException.class)
				.isThrownBy(() -> container.setConcurrency(0))
				.withMessageContaining("concurrency must be greater than 0");

		assertThatExceptionOfType(IllegalArgumentException.class)
				.isThrownBy(() -> container.setConcurrency(-1))
				.withMessageContaining("concurrency must be greater than 0");
	}

	@Test
	void shouldRejectTopicPatternAtConstruction() {
		ContainerProperties containerProperties = new ContainerProperties(Pattern.compile("test-.*"));

		assertThatExceptionOfType(IllegalArgumentException.class)
				.isThrownBy(() -> new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory,
						containerProperties))
				.withMessage("'topics' must be provided");
	}

	@Test
	void shouldRejectTopicPartitionsAtConstruction() {
		ContainerProperties containerProperties =
				new ContainerProperties(new TopicPartitionOffset("test-topic", 0));

		assertThatExceptionOfType(IllegalArgumentException.class)
				.isThrownBy(() -> new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory,
						containerProperties))
				.withMessage("'topics' must be provided");
	}

	@Test
	void shouldSupportBeanNameSetting() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		container.setBeanName("testContainer");
		assertThat(container.getBeanName()).isEqualTo("testContainer");
		assertThat(container.getListenerId()).isEqualTo("testContainer");
	}

	@Test
	void shouldSupportDefaultBeanNameSetting() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getBeanName()).isEqualTo("noBeanNameSet");
		assertThat(container.getListenerId()).isEqualTo("noBeanNameSet");
	}

	@Test
	void shouldReportRunningStateBeforeStart() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.isRunning()).isFalse();
	}

	@Test
	void shouldUseRejectingRecovererByDefault() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getShareConsumerRecordRecoverer()).isSameAs(ShareConsumerRecordRecoverer.REJECTING);
	}

	@Test
	void shouldAllowCustomShareConsumerRecordRecoverer() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		ShareConsumerRecordRecoverer customRecoverer = (record, ex) -> AcknowledgeType.RELEASE;
		container.setShareConsumerRecordRecoverer(customRecoverer);

		assertThat(container.getShareConsumerRecordRecoverer()).isSameAs(customRecoverer);
	}

	/**
	 * The programmatic entry point must configure the container the same way the
	 * endpoint-driven one does. {@code createListenerContainer(KafkaListenerEndpoint)}
	 * calls {@code initializeContainer(...)}; {@code createContainer(String...)} must
	 * too, otherwise every factory-level setting is silently dropped.
	 */
	@Test
	void createContainerByTopicsShouldApplyFactoryConfiguration() {
		ShareConsumerRecordRecoverer customRecoverer = (record, ex) -> AcknowledgeType.RELEASE;
		ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
		ShareKafkaListenerContainerFactory<String, String> factory =
				new ShareKafkaListenerContainerFactory<>(shareConsumerFactory);
		factory.setShareConsumerRecordRecoverer(customRecoverer);
		factory.setApplicationEventPublisher(publisher);
		factory.setAutoStartup(false);
		factory.setPhase(42);

		ShareKafkaMessageListenerContainer<String, String> container =
				factory.createContainer("test-topic");

		assertThat(container.getShareConsumerRecordRecoverer()).isSameAs(customRecoverer);
		assertThat(container.getApplicationEventPublisher()).isSameAs(publisher);
		assertThat(container.isAutoStartup()).isFalse();
		assertThat(container.getPhase()).isEqualTo(42);
	}

	@Test
	void factoryShouldKeepTheContainerDefaultPhaseWhenNoPhaseIsSet() {
		ShareKafkaListenerContainerFactory<String, String> factory =
				new ShareKafkaListenerContainerFactory<>(shareConsumerFactory);

		KafkaListenerEndpoint endpoint = mock(KafkaListenerEndpoint.class);
		given(endpoint.getTopics()).willReturn(List.of("test-topic"));
		given(endpoint.getConcurrency()).willReturn(null);

		assertThat(factory.createListenerContainer(endpoint).getPhase())
				.isEqualTo(AbstractShareKafkaMessageListenerContainer.DEFAULT_PHASE);
		assertThat(factory.createContainer("test-topic").getPhase())
				.isEqualTo(AbstractShareKafkaMessageListenerContainer.DEFAULT_PHASE);
	}

	@Test
	void factoryShouldApplyShareConsumerRecordRecovererToContainer() {
		ShareConsumerRecordRecoverer customRecoverer = (record, ex) -> AcknowledgeType.RELEASE;
		ShareKafkaListenerContainerFactory<String, String> factory =
				new ShareKafkaListenerContainerFactory<>(shareConsumerFactory);
		factory.setShareConsumerRecordRecoverer(customRecoverer);

		KafkaListenerEndpoint endpoint = mock(KafkaListenerEndpoint.class);
		given(endpoint.getTopics()).willReturn(java.util.List.of("test-topic"));
		given(endpoint.getConcurrency()).willReturn(null);

		ShareKafkaMessageListenerContainer<String, String> container =
				factory.createListenerContainer(endpoint);

		assertThat(container.getShareConsumerRecordRecoverer()).isSameAs(customRecoverer);
	}

	/**
	 * Verifies that even when the factory has share.acknowledgement.mode=implicit in its
	 * base configuration, the container passes share.acknowledgement.mode=explicit as an
	 * override when creating the consumer. This is the critical contract: the container
	 * must enforce explicit mode regardless of what the factory is configured with.
	 */
	@Test
	@SuppressWarnings("unchecked")
	void shouldPassExplicitOverrideToConsumerEvenWhenFactoryConfigIsImplicit() {
		ShareConsumerFactory<String, String> conflictingFactory = mock(ShareConsumerFactory.class);
		given(conflictingFactory.getConfigurationProperties())
				.willReturn(Map.of(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "implicit"));

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(conflictingFactory.createShareConsumer(any(), any(), any()))
				.willReturn(mockConsumer);
		lenient().when(mockConsumer.poll(any())).thenReturn(null);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.EXPLICIT);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(conflictingFactory, containerProperties);
		container.setBeanName("conflictWarningContainer");
		container.start();
		container.stop();

		verify(conflictingFactory).createShareConsumer(
				any(),
				any(),
				eq(Map.of(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit")));
	}

	@Test
	void shouldPassImplicitOverrideToConsumerEvenWhenFactoryConfigIsExplicit() {
		ShareConsumerFactory<String, String> conflictingFactory = mock();
		given(conflictingFactory.getConfigurationProperties())
				.willReturn(Map.of(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "explicit"));

		ShareConsumer<String, String> mockConsumer = mock();
		given(conflictingFactory.createShareConsumer(any(), any(), any()))
				.willReturn(mockConsumer);
		lenient().when(mockConsumer.poll(any())).thenReturn(null);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.IMPLICIT);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(conflictingFactory, containerProperties);
		container.setBeanName("implicitConflictContainer");
		container.start();
		container.stop();

		verify(conflictingFactory).createShareConsumer(
				any(),
				any(),
				eq(Map.of(ConsumerConfig.SHARE_ACKNOWLEDGEMENT_MODE_CONFIG, "implicit")));
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldUseClientIdFromContainerProperties() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setClientId("share-client-from-properties");

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("clientIdFromPropertiesContainer");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("share-client-from-properties"), any());
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldPreferTheClientIdSetOnTheContainer() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setClientId("share-client-from-properties");

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("clientIdOnContainerContainer");
		container.setClientId("share-client-on-container");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("share-client-on-container"), any());
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldFallBackToTheBeanNameWhenNoClientIdIsConfigured() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("beanNameFallbackContainer");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("beanNameFallbackContainer"), any());
	}

	@Test
	void factoryShouldKeepFactoryGroupIdAndClientIdWhenEndpointValuesAreEmpty() {
		ShareKafkaListenerContainerFactory<String, String> factory =
				new ShareKafkaListenerContainerFactory<>(shareConsumerFactory);
		factory.getContainerProperties().setGroupId("factory-group");
		factory.getContainerProperties().setClientId("factory-client");
		KafkaListenerEndpoint endpoint = mock(KafkaListenerEndpoint.class);
		given(endpoint.getTopics()).willReturn(List.of("test-topic"));
		given(endpoint.getConcurrency()).willReturn(null);
		// @KafkaListener without a clientIdPrefix resolves it to an empty String
		given(endpoint.getGroupId()).willReturn("");
		given(endpoint.getClientIdPrefix()).willReturn("");

		ShareKafkaMessageListenerContainer<String, String> container = factory.createListenerContainer(endpoint);

		assertThat(container.getContainerProperties().getGroupId()).isEqualTo("factory-group");
		assertThat(container.getContainerProperties().getClientId()).isEqualTo("factory-client");
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldUseCommitSyncByDefault() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());

		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener((MessageListener<String, String>) rec -> latch.countDown());

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("syncCommitContainer");
		container.start();

		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		verify(mockConsumer).commitSync();
		verify(mockConsumer, never()).commitAsync();
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldUseCommitAsyncWhenSyncShareCommitsIsFalse() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());

		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setSyncShareCommits(false);
		containerProperties.setMessageListener((MessageListener<String, String>) rec -> latch.countDown());

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("asyncCommitContainer");
		container.start();

		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		verify(mockConsumer).commitAsync();
		verify(mockConsumer, never()).commitSync();
	}

	@Test
	void shouldLogSyncCommitPartitionFailureWhenNoCallbackConfigured() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		TopicIdPartition failed = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("test-topic", 0));
		TopicIdPartition succeeded = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("test-topic", 1));
		KafkaException failure = new KafkaException("invalid record state");
		given(mockConsumer.commitSync()).willReturn(Map.of(
				failed, Optional.of(failure),
				succeeded, Optional.empty()));

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		CountDownLatch loggerReady = new CountDownLatch(1);
		stubOneBatchThenEmpty(mockConsumer, records, loggerReady);

		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener((MessageListener<String, String>) rec -> latch.countDown());

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("syncCommitFailureContainer");
		container.start();

		LogAccessor logAccessor = spyConsumerLogger(container);
		loggerReady.countDown();

		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		@SuppressWarnings("unchecked")
		ArgumentCaptor<Supplier<CharSequence>> messageCaptor = ArgumentCaptor.forClass(Supplier.class);
		verify(logAccessor).error(eq(failure), messageCaptor.capture());
		String message = messageCaptor.getValue().get().toString();
		assertThat(message).contains("Sync acknowledgement commit failed for partition");
		assertThat(message).contains(failed.toString());
		assertThat(message).doesNotContain(succeeded.toString());
		verify(mockConsumer, never()).setAcknowledgementCommitCallback(any());
	}

	@Test
	void shouldNotLogSyncCommitPartitionFailureWhenCallbackConfigured() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		TopicIdPartition failed = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("test-topic", 0));
		given(mockConsumer.commitSync())
				.willReturn(Map.of(failed, Optional.of(new KafkaException("invalid record state"))));

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		CountDownLatch loggerReady = new CountDownLatch(1);
		stubOneBatchThenEmpty(mockConsumer, records, loggerReady);

		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setAcknowledgementCommitCallback((offsets, exception) -> {
			// The client delivers this failure. The container must not log it again.
		});
		containerProperties.setMessageListener((MessageListener<String, String>) rec -> latch.countDown());

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("syncCommitCallbackContainer");
		container.start();

		LogAccessor logAccessor = spyConsumerLogger(container);
		loggerReady.countDown();

		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();

		verify(logAccessor, never()).error(any(Throwable.class),
				ArgumentMatchers.<Supplier<CharSequence>>any());
		verify(mockConsumer).setAcknowledgementCommitCallback(any());
	}

	@SuppressWarnings("unchecked")
	private static void stubOneBatchThenEmpty(ShareConsumer<String, String> mockConsumer,
			ConsumerRecords<String, String> records, CountDownLatch loggerReady) {

		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				assertThat(loggerReady.await(10, TimeUnit.SECONDS)).isTrue();
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});
	}

	private static LogAccessor spyConsumerLogger(ShareKafkaMessageListenerContainer<?, ?> container) {
		await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
				assertThat(KafkaTestUtils.getPropertyValue(container, "consumers[0]")).isNotNull());
		LogAccessor logAccessor = spy(KafkaTestUtils.getPropertyValue(container, "consumers[0].logger",
				LogAccessor.class));
		new DirectFieldAccessor(container).setPropertyValue("consumers[0].logger", logAccessor);
		return logAccessor;
	}

	@Test
	void shouldAwaitConsumerThreadStartup() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setConsumerStartTimeout(Duration.ofSeconds(5));
		containerProperties.setListenerTaskExecutor(task -> new Thread(() -> {
			try {
				Thread.sleep(200);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			task.run();
		}).start());

		@SuppressWarnings("unchecked")
		ShareConsumer<String, String> consumer = mock(ShareConsumer.class);
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("startupWaitContainer"), any()))
				.willReturn(consumer);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);
		container.setBeanName("startupWaitContainer");

		long start = System.nanoTime();
		container.start();
		long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

		try {
			assertThat(elapsed).isGreaterThanOrEqualTo(150L);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void shouldDefaultToNoAcknowledgementCommitCallback() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		assertThat(containerProperties.getAcknowledgementCommitCallback()).isNull();
	}

	@Test
	void shouldStoreCustomAcknowledgementCommitCallback() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		AcknowledgementCommitCallback customCallback = (offsets, exception) -> { };
		containerProperties.setAcknowledgementCommitCallback(customCallback);

		assertThat(containerProperties.getAcknowledgementCommitCallback()).isSameAs(customCallback);
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldRegisterCustomCallbackOnShareConsumer() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		CountDownLatch callbackRegistered = new CountDownLatch(1);
		AcknowledgementCommitCallback customCallback = (offsets, exception) -> { };

		// Signal when callback is set on the consumer
		lenient().doAnswer(invocation -> {
			callbackRegistered.countDown();
			return null;
		}).when(mockConsumer).setAcknowledgementCommitCallback(any());

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setSyncShareCommits(false);
		containerProperties.setAcknowledgementCommitCallback(customCallback);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("customCallbackContainer");
		container.start();
		assertThat(callbackRegistered.await(5, TimeUnit.SECONDS)).isTrue();
		container.stop();

		verify(mockConsumer).setAcknowledgementCommitCallback(customCallback);
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldRegisterDefaultLoggingCallbackWhenAsyncAndNoCustomCallback() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		CountDownLatch callbackRegistered = new CountDownLatch(1);
		lenient().doAnswer(invocation -> {
			callbackRegistered.countDown();
			return null;
		}).when(mockConsumer).setAcknowledgementCommitCallback(any());

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setSyncShareCommits(false);
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("defaultCallbackContainer");
		container.start();

		assertThat(callbackRegistered.await(5, TimeUnit.SECONDS)).isTrue();

		container.stop();

		verify(mockConsumer).setAcknowledgementCommitCallback(any(AcknowledgementCommitCallback.class));
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldNotRegisterCallbackWhenSyncCommits() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());

		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		CountDownLatch subscribed = new CountDownLatch(1);
		lenient().doAnswer(invocation -> {
			subscribed.countDown();
			return null;
		}).when(mockConsumer).subscribe(any(Collection.class));

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("noCallbackSyncContainer");
		container.start();

		assertThat(subscribed.await(5, TimeUnit.SECONDS)).isTrue();

		container.stop();

		verify(mockConsumer, never()).setAcknowledgementCommitCallback(any());
	}

	@SuppressWarnings("unchecked")
	@Test
	void shouldPublishStoppingAndStoppedEventsOnNormalShutdown() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock(ShareConsumer.class);
		CountDownLatch pollEnteredLatch = new CountDownLatch(1);
		CountDownLatch pollReleaseLatch = new CountDownLatch(1);
		willAnswer(invocation -> {
			pollEnteredLatch.countDown();
			pollReleaseLatch.await(10, TimeUnit.SECONDS);
			return new ConsumerRecords<>(Collections.emptyMap(), Collections.emptyMap());
		}).given(consumer).poll(any());
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		CountDownLatch stoppedLatch = new CountDownLatch(1);
		AtomicReference<Reason> stoppedReason = new AtomicReference<>();
		AtomicReference<ShareConsumer<?, ?>> stoppingConsumer = new AtomicReference<>();
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ShareConsumerStoppingEvent stoppingEvent) {
				stoppingConsumer.set(stoppingEvent.getConsumer());
			}
			else if (event instanceof ConsumerStoppedEvent stoppedEvent) {
				stoppedReason.set(stoppedEvent.getReason());
				stoppedLatch.countDown();
			}
		});

		container.start();
		assertThat(pollEnteredLatch.await(10, TimeUnit.SECONDS)).isTrue();
		pollReleaseLatch.countDown();
		container.stop();

		assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(stoppedReason.get()).isEqualTo(Reason.NORMAL);
		assertThat(stoppingConsumer.get()).isSameAs(consumer);
	}

	@SuppressWarnings("unchecked")
	@Test
	void shouldPublishLifecycleEventsInOrder() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock(ShareConsumer.class);
		CountDownLatch pollEnteredLatch = new CountDownLatch(1);
		CountDownLatch pollReleaseLatch = new CountDownLatch(1);
		willAnswer(invocation -> {
			pollEnteredLatch.countDown();
			pollReleaseLatch.await(10, TimeUnit.SECONDS);
			return new ConsumerRecords<>(Collections.emptyMap(), Collections.emptyMap());
		}).given(consumer).poll(any());
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		List<String> eventOrder = Collections.synchronizedList(new ArrayList<>());
		CountDownLatch stoppedLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStartingEvent) {
				eventOrder.add("starting");
			}
			else if (event instanceof ConsumerStartedEvent) {
				eventOrder.add("started");
			}
			else if (event instanceof ShareConsumerStoppingEvent) {
				eventOrder.add("stopping");
			}
			else if (event instanceof ConsumerStoppedEvent) {
				eventOrder.add("stopped");
				stoppedLatch.countDown();
			}
		});

		container.start();
		assertThat(pollEnteredLatch.await(10, TimeUnit.SECONDS)).isTrue();
		pollReleaseLatch.countDown();
		container.stop();

		assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(eventOrder).containsExactly("starting", "started", "stopping", "stopped");
	}

	@SuppressWarnings("unchecked")
	@Test
	void shouldPublishStoppedEventWithErrorReasonOnError() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock(ShareConsumer.class);
		willAnswer(invocation -> {
			throw new OutOfMemoryError("test error");
		}).given(consumer).poll(any());
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		CountDownLatch stoppedLatch = new CountDownLatch(1);
		AtomicReference<Reason> stoppedReason = new AtomicReference<>();
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStoppedEvent stoppedEvent) {
				stoppedReason.set(stoppedEvent.getReason());
				stoppedLatch.countDown();
			}
		});

		try {
			container.start();
			assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(stoppedReason.get()).isEqualTo(Reason.ERROR);
		}
		finally {
			container.stop();
		}
	}

	@SuppressWarnings("unchecked")
	@Test
	void shouldPublishStoppedEventWithAbnormalReasonOnException() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock(ShareConsumer.class);
		willAnswer(invocation -> {
			throw new RuntimeException("test exception");
		}).given(consumer).poll(any());
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		CountDownLatch stoppedLatch = new CountDownLatch(1);
		AtomicReference<Reason> stoppedReason = new AtomicReference<>();
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStoppedEvent stoppedEvent) {
				stoppedReason.set(stoppedEvent.getReason());
				stoppedLatch.countDown();
			}
		});

		container.start();
		assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(stoppedReason.get()).isEqualTo(Reason.ABNORMAL);
		container.stop();
	}

	@Test
	void shouldNotBeInExpectedStateAfterConsumerExitsOnException() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock();
		given(consumer.poll(any()))
				.willThrow(new RuntimeException("test exception"))
				.willAnswer(invocation -> {
					Thread.sleep(10);
					return ConsumerRecords.empty();
				});
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		CountDownLatch stoppedLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStoppedEvent) {
				stoppedLatch.countDown();
			}
		});

		assertThat(container.isInExpectedState()).isTrue();
		container.start();
		assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
		assertThat(container.isInExpectedState()).isFalse();
		container.start();
		assertThat(container.isInExpectedState()).isTrue();
		container.stop();
	}

	@Test
	void shouldNotBeInExpectedStateAfterConsumerExitsOnError() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock();
		willAnswer(invocation -> {
			throw new StackOverflowError("test error");
		}).given(consumer).poll(any());
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		CountDownLatch stoppedLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStoppedEvent) {
				stoppedLatch.countDown();
			}
		});

		container.start();
		assertThat(stoppedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
	}

	@Test
	void shouldNotBeInExpectedStateAfterStopAbnormally() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock();
		CountDownLatch pollLatch = new CountDownLatch(1);
		given(consumer.poll(any())).willAnswer(invocation -> {
			pollLatch.countDown();
			Thread.sleep(10);
			return ConsumerRecords.empty();
		});
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		container.start();
		assertThat(pollLatch.await(10, TimeUnit.SECONDS)).isTrue();
		CountDownLatch callbackLatch = new CountDownLatch(1);
		container.stopAbnormally(callbackLatch::countDown);
		assertThat(callbackLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isRunning()).isFalse();
		assertThat(container.isInExpectedState()).isFalse();
		container.start();
		assertThat(container.isInExpectedState()).isTrue();
		container.stop();
		assertThat(container.isInExpectedState()).isTrue();
	}

	@Test
	void shouldNotBeInExpectedStateAfterStopAbnormallyDuringStart() throws Exception {
		ShareConsumer<String, String> consumer = mock();
		lenient().when(consumer.poll(any())).thenAnswer(invocation -> {
			Thread.sleep(10);
			return ConsumerRecords.empty();
		});
		CountDownLatch creatingLatch = new CountDownLatch(1);
		CountDownLatch releaseLatch = new CountDownLatch(1);
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willAnswer(invocation -> {
			creatingLatch.countDown();
			assertThat(releaseLatch.await(10, TimeUnit.SECONDS)).isTrue();
			return consumer;
		});

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		SimpleAsyncTaskExecutor executor = new SimpleAsyncTaskExecutor();
		CompletableFuture<Void> start = CompletableFuture.runAsync(container::start, executor);
		assertThat(creatingLatch.await(10, TimeUnit.SECONDS)).isTrue();
		CompletableFuture<Void> stopAbnormally = CompletableFuture.runAsync(() -> container.stopAbnormally(() -> {
		}), executor);
		await().atMost(Duration.ofSeconds(10)).until(container.lifecycleLock::hasQueuedThreads);
		releaseLatch.countDown();
		start.get(10, TimeUnit.SECONDS);
		stopAbnormally.get(10, TimeUnit.SECONDS);

		assertThat(container.isRunning()).isFalse();
		assertThat(container.isInExpectedState()).isFalse();
	}

	@Test
	void shouldBeInExpectedStateAfterNormalStop() throws InterruptedException {
		ShareConsumer<String, String> consumer = mock();
		CountDownLatch pollLatch = new CountDownLatch(1);
		given(consumer.poll(any())).willAnswer(invocation -> {
			pollLatch.countDown();
			Thread.sleep(10);
			return ConsumerRecords.empty();
		});
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		container.start();
		assertThat(pollLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isTrue();
		container.stop();
		assertThat(container.isInExpectedState()).isTrue();
	}

	@Test
	void shouldPublishFailedToStartEventOnInitializationFailure() {
		given(shareConsumerFactory.getConfigurationProperties()).willReturn(Map.of());
		given(shareConsumerFactory.createShareConsumer(any(), any(), any()))
				.willThrow(new RuntimeException("failed to create consumer"));

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		AtomicReference<ConsumerFailedToStartEvent> failedEvent = new AtomicReference<>();
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerFailedToStartEvent failed) {
				failedEvent.set(failed);
			}
		});

		assertThatExceptionOfType(RuntimeException.class)
				.isThrownBy(container::start)
				.withMessage("failed to create consumer");
		assertThat(failedEvent.get()).isNotNull();
	}

	@Test
	void shouldPublishFailedToStartWhenNotAllConsumersStartWithinTimeout() throws InterruptedException {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setConsumerStartTimeout(Duration.ofMillis(50));
		ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
		executor.setCorePoolSize(1);
		executor.setMaxPoolSize(1);
		executor.afterPropertiesSet();
		containerProperties.setListenerTaskExecutor(executor);

		@SuppressWarnings("unchecked")
		ShareConsumer<String, String> firstConsumer = mock(ShareConsumer.class);
		@SuppressWarnings("unchecked")
		ShareConsumer<String, String> secondConsumer = mock(ShareConsumer.class);
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("failedStartContainer-0"), any()))
				.willReturn(firstConsumer);
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("failedStartContainer-1"), any()))
				.willReturn(secondConsumer);
		lenient().doAnswer(invocation -> {
			Thread.sleep(200);
			return new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		}).when(firstConsumer).poll(Duration.ofMillis(1000));

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);
		container.setBeanName("failedStartContainer");
		container.setConcurrency(2);
		CountDownLatch failedToStartLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerFailedToStartEvent) {
				failedToStartLatch.countDown();
			}
		});

		try {
			container.start();
			assertThat(failedToStartLatch.await(10, TimeUnit.SECONDS)).isTrue();
		}
		finally {
			container.stop();
			executor.destroy();
		}
	}

	@Test
	void terminalAcknowledgmentIsNotDowngradedByStaleRenewNotification() throws Exception {
		ShareAcknowledgment ack = captureManualAcknowledgment();
		ack.renew();
		ack.acknowledge();
		assertThat(KafkaTestUtils.getPropertyValue(ack, "acknowledgmentType", AtomicReference.class).get())
				.isEqualTo(AcknowledgeType.ACCEPT);

		// Exactly what processQueuedAcknowledgments() does when it drains the RENEW queued before the ACCEPT
		ReflectionTestUtils.invokeMethod(ack, "notifyAcknowledged", AcknowledgeType.RENEW);

		assertThat(KafkaTestUtils.getPropertyValue(ack, "acknowledgmentType", AtomicReference.class).get())
				.isEqualTo(AcknowledgeType.ACCEPT);
	}

	@Test
	void secondTerminalAcknowledgmentIsStillRejectedAfterStaleRenewNotification() throws Exception {
		ShareAcknowledgment ack = captureManualAcknowledgment();
		ack.renew();
		ack.acknowledge();
		ReflectionTestUtils.invokeMethod(ack, "notifyAcknowledged", AcknowledgeType.RENEW);

		assertThatIllegalStateException().isThrownBy(ack::reject);
	}

	@Test
	@SuppressWarnings("unchecked")
	void queuedAcknowledgmentIsDeliveredBeforeTheConsumerIsClosed() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		CountDownLatch listenerEntered = new CountDownLatch(1);
		CountDownLatch releaseListener = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					listenerEntered.countDown();
					try {
						releaseListener.await(10, TimeUnit.SECONDS);
					}
					catch (InterruptedException ex) {
						Thread.currentThread().interrupt();
						return;
					}
					acknowledgment.acknowledge();
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("stopWithQueuedAckContainer");
		container.start();
		assertThat(listenerEntered.await(10, TimeUnit.SECONDS)).isTrue();

		// Stop while the consumer thread is still inside the listener, so the acknowledgment is
		// queued after the last drain: the loop exits straight to wrapUp() when the listener returns.
		Thread stopper = new Thread(container::stop);
		stopper.start();
		int waits = 0;
		while (container.isRunning() && waits++ < 1000) {
			Thread.sleep(10);
		}
		assertThat(container.isRunning()).isFalse();
		releaseListener.countDown();
		stopper.join(10_000);

		InOrder inOrder = inOrder(mockConsumer);
		inOrder.verify(mockConsumer).acknowledge(record, AcknowledgeType.ACCEPT);
		inOrder.verify(mockConsumer).close();
	}

	@Test
	@SuppressWarnings("unchecked")
	void renewRestartsTheAcknowledgmentTimeout() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		AtomicReference<ShareAcknowledgment> captured = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setShareAcknowledgmentTimeout(Duration.ofHours(1));
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					captured.set(acknowledgment);
					latch.countDown();
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("renewTimeoutContainer");
		container.start();
		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			Object listenerConsumer = KafkaTestUtils.getPropertyValue(container, "consumers", List.class).get(0);
			Map<ConsumerRecord<?, ?>, Long> timestamps =
					KafkaTestUtils.getPropertyValue(listenerConsumer, "acknowledgmentTimestamps", Map.class);
			// Pretend the record was dispatched a while ago, still well within the timeout
			long dispatched = timestamps.get(record) - 1000;
			timestamps.put(record, dispatched);

			captured.get().renew();

			await().atMost(Duration.ofSeconds(10))
					.untilAsserted(() -> assertThat(timestamps.get(record)).isGreaterThan(dispatched));
			verify(mockConsumer).acknowledge(record, AcknowledgeType.RENEW);

			captured.get().acknowledge();

			await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(timestamps).isEmpty());
		}
		finally {
			container.stop();
		}
	}

	@Test
	void renewedRecordReturnedByPollIsNotDispatchedAgain() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecord<String, String> renewed = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		TopicPartition partition = new TopicPartition("test-topic", 0);
		AtomicInteger polls = new AtomicInteger();
		CountDownLatch renewedReturned = new CountDownLatch(1);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			int poll = polls.incrementAndGet();
			if (poll == 1) {
				return new ConsumerRecords<>(Map.of(partition, List.of(record)), Map.of());
			}
			if (poll == 2) {
				renewedReturned.countDown();
				return new ConsumerRecords<>(Map.of(partition, List.of(renewed)), Map.of());
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		AtomicInteger invocations = new AtomicInteger();
		AtomicReference<ShareAcknowledgment> captured = new AtomicReference<>();
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					invocations.incrementAndGet();
					captured.set(acknowledgment);
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("renewedRecordContainer");
		container.start();
		try {
			assertThat(renewedReturned.await(10, TimeUnit.SECONDS)).isTrue();
			await().atMost(Duration.ofSeconds(10)).until(() -> polls.get() > 2);
			assertThat(invocations.get()).isEqualTo(1);

			captured.get().acknowledge();

			await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
					verify(mockConsumer).acknowledge(record, AcknowledgeType.ACCEPT));
			assertThat(invocations.get()).isEqualTo(1);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void deferredRenewIsNotAppliedAfterLaterTerminalAcknowledgment() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		AtomicReference<ShareAcknowledgment> captured = new AtomicReference<>();
		List<AcknowledgeType> applied = Collections.synchronizedList(new ArrayList<>());
		AtomicBoolean rejectRenew = new AtomicBoolean(true);
		willAnswer(invocation -> {
			AcknowledgeType type = invocation.getArgument(1);
			if (type == AcknowledgeType.RENEW && rejectRenew.compareAndSet(true, false)) {
				// The listener completes processing while the consumer thread is applying the renewal
				captured.get().acknowledge();
				throw new IllegalStateException("The record cannot be acknowledged.");
			}
			applied.add(type);
			return null;
		}).given(mockConsumer).acknowledge(eq(record), any(AcknowledgeType.class));

		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					captured.set(acknowledgment);
					latch.countDown();
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("deferredRenewContainer");
		container.start();
		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			Object listenerConsumer = KafkaTestUtils.getPropertyValue(container, "consumers", List.class).get(0);
			Map<?, ?> pending =
					KafkaTestUtils.getPropertyValue(listenerConsumer, "pendingAcknowledgments", Map.class);

			captured.get().renew();

			await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(pending).isEmpty());
			Thread.sleep(200);
			assertThat(applied).containsExactly(AcknowledgeType.RENEW, AcknowledgeType.ACCEPT);
		}
		finally {
			container.stop();
		}
	}

	@Test
	void pendingRecordRedeliveredWithHigherDeliveryCountIsDispatchedAsNewDelivery() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> firstDelivery = deliveredRecord((short) 1);
		ConsumerRecord<String, String> redelivery = deliveredRecord((short) 2);
		TopicPartition partition = new TopicPartition("test-topic", 0);
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		CountDownLatch releaseRedelivery = new CountDownLatch(1);
		AtomicBoolean redelivered = new AtomicBoolean();
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return new ConsumerRecords<>(Map.of(partition, List.of(firstDelivery)), Map.of());
			}
			if (releaseRedelivery.getCount() == 0 && redelivered.compareAndSet(false, true)) {
				return new ConsumerRecords<>(Map.of(partition, List.of(redelivery)), Map.of());
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});
		// The lock of the first delivery expired, so the client rejects its acknowledgment
		AtomicInteger firstDeliveryAttempts = new AtomicInteger();
		willAnswer(invocation -> {
			firstDeliveryAttempts.incrementAndGet();
			throw new IllegalStateException("The record cannot be acknowledged.");
		}).given(mockConsumer).acknowledge(firstDelivery, AcknowledgeType.ACCEPT);

		List<ShareAcknowledgment> acknowledgments = Collections.synchronizedList(new ArrayList<>());
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> acknowledgments.add(acknowledgment));

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("redeliveryContainer");
		container.start();
		try {
			await().atMost(Duration.ofSeconds(10)).until(() -> acknowledgments.size() == 1);
			acknowledgments.get(0).acknowledge();
			await().atMost(Duration.ofSeconds(10)).until(() -> firstDeliveryAttempts.get() > 0);

			releaseRedelivery.countDown();

			await().atMost(Duration.ofSeconds(10)).until(() -> acknowledgments.size() == 2);
			Object listenerConsumer = KafkaTestUtils.getPropertyValue(container, "consumers", List.class).get(0);
			Map<?, ?> pending =
					KafkaTestUtils.getPropertyValue(listenerConsumer, "pendingAcknowledgments", Map.class);
			assertThat(pending.keySet()).singleElement().isEqualTo(redelivery);
			List<?> deferred = KafkaTestUtils.getPropertyValue(listenerConsumer, "deferredAcknowledgments", List.class);
			assertThat(deferred).isEmpty();
			int attemptsAfterRetirement = firstDeliveryAttempts.get();

			acknowledgments.get(1).acknowledge();

			await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
					verify(mockConsumer).acknowledge(redelivery, AcknowledgeType.ACCEPT));
			await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(pending).isEmpty());
			assertThat(firstDeliveryAttempts.get()).isEqualTo(attemptsAfterRetirement);
		}
		finally {
			container.stop();
		}
	}

	private static ConsumerRecord<String, String> deliveredRecord(short deliveryCount) {
		return new ConsumerRecord<>("test-topic", 0, 0L, ConsumerRecord.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE,
				ConsumerRecord.NULL_SIZE, ConsumerRecord.NULL_SIZE, "key", "value", new RecordHeaders(),
				Optional.empty(), Optional.of(deliveryCount));
	}

	@Test
	void acknowledgmentRejectedDuringRenewalIsRetriedAfterPoll() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock();
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock();
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		List<String> events = Collections.synchronizedList(new ArrayList<>());
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			events.add("poll");
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});
		AtomicBoolean rejectAccept = new AtomicBoolean(true);
		willAnswer(invocation -> {
			if (rejectAccept.compareAndSet(true, false)) {
				events.add("accept-rejected");
				throw new IllegalStateException("The record cannot be acknowledged.");
			}
			events.add("accept");
			return null;
		}).given(mockConsumer).acknowledge(record, AcknowledgeType.ACCEPT);

		AtomicInteger invocations = new AtomicInteger();
		AtomicReference<ShareAcknowledgment> captured = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					invocations.incrementAndGet();
					captured.set(acknowledgment);
					latch.countDown();
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("deferredAckContainer");
		container.start();
		try {
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			Object listenerConsumer = KafkaTestUtils.getPropertyValue(container, "consumers", List.class).get(0);
			Map<?, ?> pending =
					KafkaTestUtils.getPropertyValue(listenerConsumer, "pendingAcknowledgments", Map.class);

			captured.get().acknowledge();

			await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(pending).isEmpty());
			List<String> snapshot;
			synchronized (events) {
				snapshot = new ArrayList<>(events);
			}
			int rejected = snapshot.indexOf("accept-rejected");
			int accepted = snapshot.indexOf("accept");
			assertThat(rejected).isNotNegative();
			assertThat(accepted).isGreaterThan(rejected);
			assertThat(snapshot.subList(rejected, accepted)).contains("poll");
			await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
				synchronized (events) {
					assertThat(events.subList(events.indexOf("accept"), events.size())).contains("poll");
				}
			});
			assertThat(Collections.frequency(snapshot, "accept")).isEqualTo(1);
			assertThat(invocations.get()).isEqualTo(1);
		}
		finally {
			container.stop();
		}
	}

	@SuppressWarnings("unchecked")
	private ShareAcknowledgment captureManualAcknowledgment() throws Exception {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		given(mockFactory.getConfigurationProperties()).willReturn(Map.of());
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any(), any())).willReturn(mockConsumer);

		ConsumerRecord<String, String> record = new ConsumerRecord<>("test-topic", 0, 0L, "key", "value");
		ConsumerRecords<String, String> records = new ConsumerRecords<>(
				Map.of(new TopicPartition("test-topic", 0), List.of(record)), Map.of());
		AtomicBoolean firstPoll = new AtomicBoolean(true);
		given(mockConsumer.poll(any())).willAnswer(invocation -> {
			if (firstPoll.compareAndSet(true, false)) {
				return records;
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});

		AtomicReference<ShareAcknowledgment> captured = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(1);
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setShareAckMode(ShareAckMode.MANUAL);
		containerProperties.setMessageListener((AcknowledgingShareConsumerAwareMessageListener<String, String>)
				(rec, acknowledgment, consumer) -> {
					captured.set(acknowledgment);
					latch.countDown();
				});

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("staleRenewContainer");
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		// Stop first so the consumer thread no longer drains the queue; everything after this is deterministic.
		container.stop();

		ShareAcknowledgment ack = captured.get();
		assertThat(ack).isNotNull();
		return ack;
	}

}
