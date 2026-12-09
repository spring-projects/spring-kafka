/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.kafka.config.KafkaListenerEndpoint;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.core.ShareConsumerFactory;
import org.springframework.kafka.event.ConsumerFailedToStartEvent;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link ShareKafkaMessageListenerContainer}.
 * These tests focus on configuration validation and setup logic.
 * Message processing, acknowledgment behavior, and error handling are covered
 * by integration tests in {@link ShareKafkaMessageListenerContainerIntegrationTests}.
 *
 * @author Soby Chacko
 * @author Kumar Gaurav
 * @author Burak Kalayci
 * @author Minju Kim
 * @author Tanishq Choudhary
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
	void shouldConfigureExplicitModeCorrectly() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setExplicitShareAcknowledgment(true);
		containerProperties.setMessageListener(ackListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().isExplicitShareAcknowledgment())
				.isTrue();
	}

	@Test
	void shouldConfigureImplicitModeByDefault() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().isExplicitShareAcknowledgment())
				.isFalse();
	}

	@Test
	void shouldFailWhenExplicitModeUsedWithNonAcknowledgingListener() {
		// Given: A container with explicit acknowledgment mode
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setExplicitShareAcknowledgment(true);
		// Using a non-acknowledging listener (just GenericMessageListener)
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		// Starting the container should fail with validation error
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(container::start)
				.withMessageContaining("Explicit acknowledgment mode requires an AcknowledgingShareConsumerAwareMessageListener");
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

		// Should not be running before start
		assertThat(container.isRunning()).isFalse();
	}

	@Test
	void shouldSupportContainerProperties() {
		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(ackListener);
		containerProperties.setExplicitShareAcknowledgment(true);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(shareConsumerFactory, containerProperties);

		assertThat(container.getContainerProperties().isExplicitShareAcknowledgment())
				.isTrue();
	}

	/**
	 * The programmatic entry point must configure the container the same way the
	 * endpoint-driven one does. {@code createListenerContainer(KafkaListenerEndpoint)}
	 * calls {@code initializeContainer(...)}; {@code createContainer(String...)} must
	 * too, otherwise every factory-level setting is silently dropped.
	 */
	@Test
	void createContainerByTopicsShouldApplyFactoryConfiguration() {
		ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
		ShareKafkaListenerContainerFactory<String, String> factory =
				new ShareKafkaListenerContainerFactory<>(shareConsumerFactory);
		factory.setApplicationEventPublisher(publisher);
		factory.setAutoStartup(false);
		factory.setPhase(42);

		ShareKafkaMessageListenerContainer<String, String> container =
				factory.createContainer("test-topic");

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
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("startupWaitContainer")))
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
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("failedStartContainer-0")))
				.willReturn(firstConsumer);
		given(this.shareConsumerFactory.createShareConsumer(any(), eq("failedStartContainer-1")))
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
	@SuppressWarnings("unchecked")
	void shouldUseClientIdFromContainerProperties() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setClientId("share-client-from-properties");

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("clientIdFromPropertiesContainer");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("share-client-from-properties"));
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldPreferTheClientIdSetOnTheContainer() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);
		containerProperties.setClientId("share-client-from-properties");

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("clientIdOnContainerContainer");
		container.setClientId("share-client-on-container");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("share-client-on-container"));
	}

	@Test
	@SuppressWarnings("unchecked")
	void shouldFallBackToTheBeanNameWhenNoClientIdIsConfigured() {
		ShareConsumerFactory<String, String> mockFactory = mock(ShareConsumerFactory.class);
		ShareConsumer<String, String> mockConsumer = mock(ShareConsumer.class);
		given(mockFactory.createShareConsumer(any(), any())).willReturn(mockConsumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(mockFactory, containerProperties);
		container.setBeanName("beanNameFallbackContainer");
		container.start();
		container.stop();

		verify(mockFactory).createShareConsumer(any(), eq("beanNameFallbackContainer"));
	}

	@Test
	void shouldNotBeInExpectedStateAfterConsumerExitsOnException() {
		ShareConsumer<String, String> consumer = mock();
		given(consumer.poll(any()))
				.willThrow(new RuntimeException("test exception"))
				.willAnswer(invocation -> {
					Thread.sleep(10);
					return ConsumerRecords.empty();
				});
		given(this.shareConsumerFactory.createShareConsumer(any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);

		assertThat(container.isInExpectedState()).isTrue();
		container.start();
		verify(consumer, timeout(10_000)).close();
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
		assertThat(container.isInExpectedState()).isFalse();
		container.start();
		assertThat(container.isInExpectedState()).isTrue();
		container.stop();
	}

	@Test
	void shouldNotBeInExpectedStateAfterConsumerExitsOnError() {
		ShareConsumer<String, String> consumer = mock();
		willAnswer(invocation -> {
			throw new StackOverflowError("test error");
		}).given(consumer).poll(any());
		given(this.shareConsumerFactory.createShareConsumer(any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);

		container.start();
		verify(consumer, timeout(10_000)).close();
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
		given(this.shareConsumerFactory.createShareConsumer(any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);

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
		given(this.shareConsumerFactory.createShareConsumer(any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		CountDownLatch startingLatch = new CountDownLatch(1);
		CountDownLatch releaseLatch = new CountDownLatch(1);
		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties) {

					@Override
					protected void doStart() {
						startingLatch.countDown();
						try {
							assertThat(releaseLatch.await(10, TimeUnit.SECONDS)).isTrue();
						}
						catch (InterruptedException e) {
							Thread.currentThread().interrupt();
						}
						super.doStart();
					}

				};

		SimpleAsyncTaskExecutor executor = new SimpleAsyncTaskExecutor();
		CompletableFuture<Void> start = CompletableFuture.runAsync(container::start, executor);
		assertThat(startingLatch.await(10, TimeUnit.SECONDS)).isTrue();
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
		given(this.shareConsumerFactory.createShareConsumer(any(), any())).willReturn(consumer);

		ContainerProperties containerProperties = new ContainerProperties("test-topic");
		containerProperties.setMessageListener(messageListener);

		ShareKafkaMessageListenerContainer<String, String> container =
				new ShareKafkaMessageListenerContainer<>(this.shareConsumerFactory, containerProperties);

		container.start();
		assertThat(pollLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isTrue();
		container.stop();
		assertThat(container.isInExpectedState()).isTrue();
	}

}
