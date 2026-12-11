/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.aopalliance.intercept.MethodInterceptor;
import org.apache.commons.logging.LogFactory;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.consumer.RetriableCommitFailedException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnreleasedInstanceIdException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.event.ConsumerPausedEvent;
import org.springframework.kafka.event.ConsumerResumedEvent;
import org.springframework.kafka.event.ConsumerRetryAuthEvent;
import org.springframework.kafka.event.ConsumerRetryAuthSuccessfulEvent;
import org.springframework.kafka.event.ConsumerStartedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.event.ConsumerStoppedEvent.Reason;
import org.springframework.kafka.event.ConsumerStoppingEvent;
import org.springframework.kafka.event.ContainerStoppedEvent;
import org.springframework.kafka.event.NonResponsiveConsumerEvent;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.ContainerProperties.AssignmentCommitOption;
import org.springframework.kafka.listener.adapter.FilteringMessageListenerAdapter;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.LogIfLevelEnabled.Level;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.kafka.support.TopicPartitionOffset.SeekPosition;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.kafka.transaction.KafkaAwareTransactionManager;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests for the listener container.
 *
 * @author Gary Russell
 * @author Martin Dam
 * @author Artem Bilan
 * @author Loic Talhouarne
 * @author Lukasz Kaminski
 * @author Ray Chuan Tay
 * @author Daniel Gentes
 * @author Soby Chacko
 * @author Wang Zhiyang
 * @author Mikael Carlstedt
 * @author Borahm Lee
 * @author Sanghyeok An
 * @author WooSeung Kim
 * @author Seongyun Hwang
 */
@EmbeddedKafka(topics = { KafkaMessageListenerContainerTests.topic1, KafkaMessageListenerContainerTests.topic2,
		KafkaMessageListenerContainerTests.topic3, KafkaMessageListenerContainerTests.topic4,
		KafkaMessageListenerContainerTests.topic5, KafkaMessageListenerContainerTests.topic6,
		KafkaMessageListenerContainerTests.topic7, KafkaMessageListenerContainerTests.topic8,
		KafkaMessageListenerContainerTests.topic9, KafkaMessageListenerContainerTests.topic10,
		KafkaMessageListenerContainerTests.topic11, KafkaMessageListenerContainerTests.topic12,
		KafkaMessageListenerContainerTests.topic13, KafkaMessageListenerContainerTests.topic14,
		KafkaMessageListenerContainerTests.topic15, KafkaMessageListenerContainerTests.topic16,
		KafkaMessageListenerContainerTests.topic17, KafkaMessageListenerContainerTests.topic18,
		KafkaMessageListenerContainerTests.topic19, KafkaMessageListenerContainerTests.topic20,
		KafkaMessageListenerContainerTests.topic21, KafkaMessageListenerContainerTests.topic22,
		KafkaMessageListenerContainerTests.topic23, KafkaMessageListenerContainerTests.topic24 })
public class KafkaMessageListenerContainerTests {

	private final LogAccessor logger = new LogAccessor(LogFactory.getLog(this.getClass()));

	public static final String topic1 = "testTopic1";

	public static final String topic2 = "testTopic2";

	public static final String topic3 = "testTopic3";

	public static final String topic4 = "testTopic4";

	public static final String topic5 = "testTopic5";

	public static final String topic6 = "testTopic6";

	public static final String topic7 = "testTopic7";

	public static final String topic8 = "testTopic8";

	public static final String topic9 = "testTopic9";

	public static final String topic10 = "testTopic10";

	public static final String topic11 = "testTopic11";

	public static final String topic12 = "testTopic12";

	public static final String topic13 = "testTopic13";

	public static final String topic14 = "testTopic14";

	public static final String topic15 = "testTopic15";

	public static final String topic16 = "testTopic16";

	public static final String topic17 = "testTopic17";

	public static final String topic18 = "testTopic18";

	public static final String topic19 = "testTopic19";

	public static final String topic20 = "testTopic20";

	public static final String topic21 = "testTopic21";

	public static final String topic22 = "testTopic22";

	public static final String topic23 = "testTopic23";

	public static final String topic24 = "testTopic24";

	public static final String topic25 = "testTopic24";

	private static EmbeddedKafkaBroker embeddedKafka;

	@BeforeAll
	public static void setup() {
		embeddedKafka = EmbeddedKafkaCondition.getBroker();
	}

	@Test
	public void testDelegateType() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "delegate", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic3);
		containerProps.setShutdownTimeout(60_000L);
		final AtomicReference<StackTraceElement[]> trace = new AtomicReference<>();
		final CountDownLatch latch1 = new CountDownLatch(1);
		containerProps.setMessageListener((MessageListener<Integer, String>) record -> {
			trace.set(new RuntimeException().getStackTrace());
			latch1.countDown();
		});
		ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
		scheduler.setPoolSize(10);
		scheduler.initialize();
		containerProps.setListenerTaskExecutor(scheduler);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("delegate");
		AtomicReference<List<TopicPartitionOffset>> offsets = new AtomicReference<>();
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppingEvent event) {
				offsets.set(event.getPartitions().stream()
						.map(p -> new TopicPartitionOffset(p.topic(), p.partition(),
								event.getConsumer().position(p, Duration.ofMillis(10_000))))
						.collect(Collectors.toList()));
			}
		});
		assertThat(container.getGroupId()).isEqualTo("delegate");
		container.start();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic3);
		template.sendDefault(0, 0, "foo");
		template.flush();

		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		// Stack traces are environment dependent - verified in eclipse
		//		assertThat(trace.get()[1].getMethodName()).contains("invokeRecordListener");
		container.stop();
		List<TopicPartitionOffset> list = offsets.get();
		assertThat(list).isNotNull();
		list.forEach(tpio -> {
				if (tpio.getPartition() == 0) {
					assertThat(tpio.getOffset()).isEqualTo(1);
				}
				else {
					assertThat(tpio.getOffset()).isEqualTo(0);
				}
		});
		final CountDownLatch latch2 = new CountDownLatch(1);
		FilteringMessageListenerAdapter<Integer, String> filtering = new FilteringMessageListenerAdapter<>(m -> {
			trace.set(new RuntimeException().getStackTrace());
			latch2.countDown();
		}, d -> false);
		filtering = new FilteringMessageListenerAdapter<>(filtering, d -> false); // two levels of nesting
		container.getContainerProperties().setMessageListener(filtering);
		container.start();
		assertThat(KafkaTestUtils.getPropertyValue(container, "listenerConsumer.listenerType"))
				.isEqualTo(ListenerType.SIMPLE);
		template.sendDefault(0, 0, "foo");
		assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		final CountDownLatch latch3 = new CountDownLatch(1);
		filtering = new FilteringMessageListenerAdapter<>(
				(AcknowledgingConsumerAwareMessageListener<Integer, String>) (d, a, c) -> {
					trace.set(new RuntimeException().getStackTrace());
					latch3.countDown();
				}, d -> false);
		container.getContainerProperties().setMessageListener(filtering);
		container.start();
		assertThat(KafkaTestUtils.getPropertyValue(container, "listenerConsumer.listenerType"))
				.isEqualTo(ListenerType.ACKNOWLEDGING_CONSUMER_AWARE);
		template.sendDefault(0, 0, "foo");
		assertThat(latch3.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		long t = System.currentTimeMillis();
		container.stop();
		assertThat(System.currentTimeMillis() - t).isLessThan(5000L);

		pf.destroy();
		scheduler.shutdown();
	}

	@Test
	public void testNoResetPolicy() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "delegate", false);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic17);
		final AtomicReference<StackTraceElement[]> trace = new AtomicReference<>();
		final CountDownLatch latch1 = new CountDownLatch(1);
		containerProps.setMessageListener((MessageListener<Integer, String>) record -> {
			trace.set(new RuntimeException().getStackTrace());
			latch1.countDown();
		});
		containerProps.setGroupId("delegateGroup");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("delegate");
		assertThat(container.getGroupId()).isEqualTo("delegateGroup");
		container.start();

		int n = 0;
		while (n++ < 200 && container.isRunning()) {
			Thread.sleep(100);
		}
		assertThat(container.isRunning()).isFalse();
	}

	@Test
	public void testListenerTypes() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "lt1", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic4);

		final CountDownLatch latch = new CountDownLatch(8);
		final BitSet bits = new BitSet(8);
		containerProps.setMessageListener((MessageListener<Integer, String>) m -> {
			this.logger.info("lt1");
			synchronized (bits) {
				bits.set(0);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container1 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container1.setBeanName("lt1");
		container1.start();

		props.put("group.id", "lt2");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((AcknowledgingMessageListener<Integer, String>) (m, a) -> {
			this.logger.info("lt2");
			synchronized (bits) {
				bits.set(1);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container2 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container2.setBeanName("lt2");
		container2.start();

		props.put("group.id", "lt3");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((ConsumerAwareMessageListener<Integer, String>) (m, c) -> {
			this.logger.info("lt3");
			synchronized (bits) {
				bits.set(2);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container3 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container3.setBeanName("lt3");
		container3.start();

		props.put("group.id", "lt4");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((AcknowledgingConsumerAwareMessageListener<Integer, String>) (m, a, c) -> {
			this.logger.info("lt4");
			synchronized (bits) {
				bits.set(3);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container4 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container4.setBeanName("lt4");
		container4.start();

		props.put("group.id", "lt5");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) m -> {
			this.logger.info("lt5");
			synchronized (bits) {
				bits.set(4);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container5 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container5.setBeanName("lt5");
		container5.start();

		props.put("group.id", "lt6");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((BatchAcknowledgingMessageListener<Integer, String>) (m, a) -> {
			this.logger.info("lt6");
			synchronized (bits) {
				bits.set(5);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container6 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container6.setBeanName("lt6");
		container6.start();

		props.put("group.id", "lt7");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps.setMessageListener((BatchConsumerAwareMessageListener<Integer, String>) (m, c) -> {
			this.logger.info("lt7");
			synchronized (bits) {
				bits.set(6);
			}
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container7 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container7.setBeanName("lt7");
		container7.start();

		props.put("group.id", "lt8");
		cf = new DefaultKafkaConsumerFactory<>(props);
		containerProps
				.setMessageListener((BatchAcknowledgingConsumerAwareMessageListener<Integer, String>) (m, a, c) -> {
					this.logger.info("lt8");
					synchronized (bits) {
						bits.set(7);
					}
					latch.countDown();
				});
		KafkaMessageListenerContainer<Integer, String> container8 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container8.setBeanName("lt8");
		container8.start();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic4);
		template.sendDefault(0, 0, "foo");
		template.flush();
		pf.destroy();

		assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(bits.cardinality()).isEqualTo(8);

		container1.stop();
		container2.stop();
		container3.stop();
		container4.stop();
		container5.stop();
		container6.stop();
		container7.stop();
		container8.stop();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testCommitsAreFlushedOnStop() throws Exception {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "flushedOnStop", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = spy(new DefaultKafkaConsumerFactory<>(props));
		AtomicReference<Consumer<Integer, String>> consumer = new AtomicReference<>();
		willAnswer(inv -> {
			consumer.set((Consumer<Integer, String>) spy(inv.callRealMethod()));
			return consumer.get();
		}).given(cf).createConsumer(any(), any(), any(), any());
		ContainerProperties containerProps = new ContainerProperties(topic5);
		containerProps.setAckCount(1);
		// set large values, ensuring that commits don't happen before `stop()`
		containerProps.setAckTime(20000);
		containerProps.setAckCount(20000);
		containerProps.setAckMode(AckMode.COUNT_TIME);
		containerProps.setAssignmentCommitOption(AssignmentCommitOption.ALWAYS);

		final CountDownLatch latch = new CountDownLatch(4);
		containerProps.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("flushed: " + message);
			latch.countDown();
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testManualFlushed");

		container.start();
		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic5);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 2, "bar");
		template.flush();
		Thread.sleep(300);
		template.sendDefault(0, 0, "fiz");
		template.sendDefault(1, 2, "buz");
		template.flush();

		// Verify that commitSync is called when paused
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		// Verify that just the initial commit is processed before stop
		verify(consumer.get(), times(1)).commitSync(anyMap(), any());
		container.stop();
		// Verify that a commit has been made on stop
		verify(consumer.get(), times(2)).commitSync(anyMap(), any());
	}

	@Test
	public void testRecordAck() throws Exception {
		logger.info("Start record ack");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test6", false);
		props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic6);
		containerProps.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("record ack: " + message);
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setIdleBetweenPolls(1000L);
		//		containerProps.setCommitLogLevel(LogIfLevelEnabled.Level.WARN);

		CountDownLatch stubbingComplete = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete);
		container.setBeanName("testRecordAcks");
		container.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container);
		final CountDownLatch latch = new CountDownLatch(2);
		final List<Long> recordTime = new ArrayList<>();
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 2) {
						recordTime.add(System.currentTimeMillis());
						latch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete.countDown();
		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic6);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "qux");
		template.flush();
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(recordTime.get(1) - recordTime.get(0)).isGreaterThanOrEqualTo(1000L);
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic6, 0), new TopicPartition(topic6, 1)));
		assertThat(consumer.position(new TopicPartition(topic6, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic6, 1))).isEqualTo(2);
		container.stop();
		consumer.close();
		logger.info("Stop record ack");
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testRecordAckMock() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setMissingTopicsFatal(false);
		List<String> advised = new ArrayList<>();
		MethodInterceptor advice1 = invoc -> {
			advised.add("one");
			return invoc.proceed();
		};
		MethodInterceptor advice2 = invoc -> {
			advised.add("two");
			return invoc.proceed();
		};
		containerProps.setAdviceChain(advice1, advice2);
		final CountDownLatch latch = new CountDownLatch(2);
		MessageListener<Integer, String> messageListener = spy(
				new MessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data) {
						latch.countDown();
						if (latch.getCount() == 0) {
							records.clear();
						}
					}

				});

		final CountDownLatch commitLatch = new CountDownLatch(2);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(messageListener, consumer);
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(messageListener).onMessage(any(ConsumerRecord.class));
		inOrder.verify(consumer).commitSync(anyMap(), any());
		inOrder.verify(messageListener).onMessage(any(ConsumerRecord.class));
		inOrder.verify(consumer).commitSync(anyMap(), any());
		container.destroy();
		assertThat(advised).containsExactly("one", "two", "one", "two");
		assertThat(container.isRunning()).isFalse();
	}

	@ParameterizedTest(name = "{index} AckMode.{0}")
	@EnumSource(value = AckMode.class, names = { "MANUAL", "MANUAL_IMMEDIATE" })
	@SuppressWarnings("unchecked")
	void testInOrderAck(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar"),
				new ConsumerRecord<>("foo", 0, 2L, 1, "baz"),
				new ConsumerRecord<>("foo", 0, 3L, 1, "qux")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset topicPartition = new TopicPartitionOffset("foo", 0);
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(true);
		final CountDownLatch latch = new CountDownLatch(4);
		final List<Acknowledgment> acks = new ArrayList<>();
		final AtomicReference<IllegalStateException> illegal = new AtomicReference<>();
		AcknowledgingMessageListener<Integer, String> messageListener = (data, ack) -> {
			if (latch.getCount() == 4) {
				try {
					ack.nack(Duration.ofSeconds(1));
				}
				catch (IllegalStateException ex) {
					illegal.set(ex);
				}
			}
			latch.countDown();
			acks.add(ack);
			if (latch.getCount() == 0) {
				records.clear();
				acks.get(3).acknowledge();
				acks.get(2).acknowledge();
				acks.get(1).acknowledge();
				acks.get(0).acknowledge();
			}
		};

		final CountDownLatch commitLatch = new CountDownLatch(1);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		verify(consumer, times(1)).commitSync(any(), any());
		verify(consumer).commitSync(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(4L)),
				Duration.ofMinutes(1));
		container.stop();
		assertThat(illegal.get()).isNotNull();
	}

	@ParameterizedTest(name = "{index} AckMode.{0}")
	@EnumSource(value = AckMode.class, names = { "MANUAL" })
	@SuppressWarnings("unchecked")
	void testInOrderAckOffsetGapLargerThan1ManualAck(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				// Simulate offset gap in transaction context, the gap is often larger than 1, an additional offset for control record offset
				new ConsumerRecord<>("foo", 0, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(7)),
				new ConsumerRecord<>("foo", 0, 2L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bar", new RecordHeaders(), Optional.of(9)),
				new ConsumerRecord<>("foo", 0, 4L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "baz", new RecordHeaders(), Optional.of(11)),
				new ConsumerRecord<>("foo", 0, 6L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "qux", new RecordHeaders(), Optional.of(13))));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset topicPartition = new TopicPartitionOffset("foo", 0);
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(true);
		final CountDownLatch latch = new CountDownLatch(4);
		final List<Acknowledgment> acks = new ArrayList<>();
		final AtomicReference<IllegalStateException> illegal = new AtomicReference<>();
		AcknowledgingMessageListener<Integer, String> messageListener = (data, ack) -> {
			if (latch.getCount() == 4) {
				try {
					ack.nack(Duration.ofSeconds(1));
				}
				catch (IllegalStateException ex) {
					illegal.set(ex);
				}
			}
			latch.countDown();
			acks.add(ack);
			if (latch.getCount() == 0) {
				records.clear();
				acks.get(3).acknowledge();
				verify(consumer, never()).commitSync(anyMap(), any());
				acks.get(0).acknowledge();
				acks.get(1).acknowledge();
				acks.get(2).acknowledge();
			}
		};

		final CountDownLatch commitLatch = new CountDownLatch(1);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		// Assume that all async messages are acked
		verify(consumer).commitSync(
				Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(7L, Optional.of(13), "")),
				Duration.ofMinutes(1));
		verify(consumer, times(1)).commitSync(any(), any());
		container.stop();
		assertThat(illegal.get()).isNotNull();
	}

	@ParameterizedTest(name = "{index} AckMode.{0}")
	@EnumSource(value = AckMode.class, names = { "MANUAL_IMMEDIATE" })
	@SuppressWarnings("unchecked")
	void testInOrderAckOffsetGapLargerThan1ManualImmediateAck(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				// Simulate offset gap in transaction context, the gap is often larger than 1, an additional offset for control record offset
				new ConsumerRecord<>("foo", 0, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(7)),
				new ConsumerRecord<>("foo", 0, 2L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bar", new RecordHeaders(), Optional.of(9)),
				new ConsumerRecord<>("foo", 0, 4L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "baz", new RecordHeaders(), Optional.of(11)),
				new ConsumerRecord<>("foo", 0, 6L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "qux", new RecordHeaders(), Optional.of(13))));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset topicPartition = new TopicPartitionOffset("foo", 0);
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(true);
		final CountDownLatch latch = new CountDownLatch(4);
		final List<Acknowledgment> acks = new ArrayList<>();
		final AtomicReference<IllegalStateException> illegal = new AtomicReference<>();
		AcknowledgingMessageListener<Integer, String> messageListener = (data, ack) -> {
			if (latch.getCount() == 4) {
				try {
					ack.nack(Duration.ofSeconds(1));
				}
				catch (IllegalStateException ex) {
					illegal.set(ex);
				}
			}
			latch.countDown();
			acks.add(ack);
			if (latch.getCount() == 0) {
				records.clear();
				acks.get(3).acknowledge();
				verify(consumer, never()).commitSync(anyMap(), any());
				acks.get(0).acknowledge();
				acks.get(1).acknowledge();
				acks.get(2).acknowledge();
			}
		};

		final CountDownLatch commitLatch = new CountDownLatch(3);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		// Assume that all async messages are acked
		verify(consumer).commitSync(
				Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(7L, Optional.of(13), "")),
				Duration.ofMinutes(1));
		verify(consumer, times(3)).commitSync(any(), any());

		container.stop();
		assertThat(illegal.get()).isNotNull();
	}

	@ParameterizedTest(name = "{index} AckMode.{0}")
	@EnumSource(value = AckMode.class, names = { "MANUAL" })
	@SuppressWarnings("unchecked")
	void testInOrderAckStillUnackedOffsetBetweenCurrentAckingOffsetAndDeferredOffset(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar"),
				new ConsumerRecord<>("foo", 0, 2L, 1, "baz"),
				new ConsumerRecord<>("foo", 0, 3L, 1, "qux"),
				new ConsumerRecord<>("foo", 0, 4L, 1, "quz")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset topicPartition = new TopicPartitionOffset("foo", 0);
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(true);
		final CountDownLatch latch = new CountDownLatch(5);
		final List<Acknowledgment> acks = new ArrayList<>();
		final AtomicReference<IllegalStateException> illegal = new AtomicReference<>();
		AcknowledgingMessageListener<Integer, String> messageListener = (data, ack) -> {
			if (latch.getCount() == 5) {
				try {
					ack.nack(Duration.ofSeconds(1));
				}
				catch (IllegalStateException ex) {
					illegal.set(ex);
				}
			}
			latch.countDown();
			acks.add(ack);
			if (latch.getCount() == 0) {
				records.clear();
				acks.get(2).acknowledge();
				acks.get(3).acknowledge();
				acks.get(0).acknowledge();
				acks.get(1).acknowledge();
				acks.get(4).acknowledge();
			}
		};

		final CountDownLatch commitLatch = new CountDownLatch(1);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		// Assume that all async messages are acked
		verify(consumer).commitSync(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(5L)),
				Duration.ofMinutes(1));
		verify(consumer, times(1)).commitSync(any(), any());
		container.stop();
		assertThat(illegal.get()).isNotNull();
	}

	private static Stream<Arguments> testInOrderAckPauseUntilAckedParameters() {
		return Stream.of(
				Arguments.of(AckMode.MANUAL, false),
				Arguments.of(AckMode.MANUAL, true),
				Arguments.of(AckMode.MANUAL_IMMEDIATE, false),
				Arguments.of(AckMode.MANUAL_IMMEDIATE, true));
	}

	@ParameterizedTest(name = "{index} AckMode.{0} batch:{1}")
	@MethodSource("testInOrderAckPauseUntilAckedParameters")
	@SuppressWarnings("unchecked")
	void testInOrderAckPauseUntilAcked(AckMode ackMode, boolean batch) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records1 = new HashMap<>();
		records1.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar"),
				new ConsumerRecord<>("foo", 0, 2L, 1, "baz"),
				new ConsumerRecord<>("foo", 0, 3L, 1, "qux")));
		ConsumerRecords<Integer, String> consumerRecords1 = new ConsumerRecords<>(records1, Map.of());
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records2 = new HashMap<>();
		records2.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 4L, 1, "fiz")));
		ConsumerRecords<Integer, String> consumerRecords2 = new ConsumerRecords<>(records2, Map.of());
		ConsumerRecords<Integer, String> empty = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean paused = new AtomicBoolean();
		AtomicBoolean polledWhilePaused = new AtomicBoolean();
		AtomicReference<Collection<TopicPartition>> pausedParts = new AtomicReference<>(Collections.emptySet());
		final CountDownLatch pauseLatch = new CountDownLatch(1);
		willAnswer(inv -> {
			paused.set(true);
			pausedParts.set(new HashSet<>(inv.getArgument(0)));
			pauseLatch.countDown();
			return null;
		}).given(consumer).pause(any());
		willAnswer(inv -> {
			paused.set(false);
			pausedParts.set(Collections.emptySet());
			return null;
		}).given(consumer).resume(any());
		willAnswer(inv -> {
			return pausedParts.get();
		}).given(consumer).paused();
		willAnswer(inv -> {
			return Collections.singleton(new TopicPartition("foo", 0));
		}).given(consumer).assignment();
		AtomicInteger polled = new AtomicInteger();
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			if (paused.get()) {
				polledWhilePaused.set(true);
				return empty;
			}
			else {
				if (polled.incrementAndGet() == 1) {
					return consumerRecords1;
				}
				else if (polled.get() == 2) {
					return consumerRecords2;
				}
				return empty;
			}
		});
		TopicPartitionOffset topicPartition = new TopicPartitionOffset("foo", 0);
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.MANUAL);
		containerProps.setAsyncAcks(true);
		containerProps.setCommitLogLevel(Level.WARN);
		final CountDownLatch latch1 = new CountDownLatch(4);
		final CountDownLatch latch2 = new CountDownLatch(5);
		final List<Acknowledgment> acks = new ArrayList<>();
		if (batch) {
			BatchAcknowledgingMessageListener<Integer, String> batchML = (data, ack) -> {
				acks.add(ack);
				data.forEach(rec -> {
					latch1.countDown();
					latch2.countDown();
					if (latch2.getCount() == 0) {
						ack.acknowledge();
					}
				});
			};
			containerProps.setMessageListener(batchML);
		}
		else {
			AcknowledgingMessageListener<Integer, String> messageListener = (data, ack) -> {
				latch1.countDown();
				latch2.countDown();
				acks.add(ack);
				if (latch1.getCount() == 0 && !records1.isEmpty()
						&& records1.values().iterator().next().size() == 4) {
					acks.get(3).acknowledge();
					acks.get(2).acknowledge();
					acks.get(1).acknowledge();
				}
				if (latch2.getCount() == 0) {
					acks.get(4).acknowledge();
				}
			};
			containerProps.setMessageListener(messageListener);
		}

		final CountDownLatch commitLatch = new CountDownLatch(2);
		final List<Long> committed = new ArrayList<>();

		willAnswer(inv -> {
					Map<TopicPartition, OffsetAndMetadata> offsets = inv.getArgument(0);
					committed.add(offsets.values().iterator().next().offset());
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pauseLatch.await(10, TimeUnit.SECONDS)).isTrue();
		acks.get(0).acknowledge();
		assertThat(latch2.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(committed.get(0)).isEqualTo(4L);
		assertThat(committed.get(1)).isEqualTo(5L);
		assertThat(polledWhilePaused.get()).isTrue();
		verify(consumer, times(2)).commitSync(any(), any());
		verify(consumer).commitSync(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(4L)),
				Duration.ofMinutes(1));
		verify(consumer).commitSync(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(5L)),
				Duration.ofMinutes(1));
		verify(consumer).pause(any());
		verify(consumer).resume(any());
		container.stop();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testRecordAckAfterRecoveryMock() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setMissingTopicsFatal(false);
		final CountDownLatch latch = new CountDownLatch(2);
		MessageListener<Integer, String> messageListener = spy(
				new MessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data) {
						latch.countDown();
						if (latch.getCount() == 0) {
							records.clear();
						}
						if (data.offset() == 1L) {
							throw new IllegalStateException();
						}
					}

				});

		final CountDownLatch commitLatch = new CountDownLatch(2);

		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		DefaultErrorHandler errorHandler = spy(new DefaultErrorHandler(new FixedBackOff(0L, 0)));
		container.setCommonErrorHandler(errorHandler);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(messageListener, consumer, errorHandler);
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(messageListener).onMessage(any(ConsumerRecord.class));
		inOrder.verify(consumer).commitSync(anyMap(), any());
		inOrder.verify(messageListener).onMessage(any(ConsumerRecord.class));
		inOrder.verify(errorHandler).handleRemaining(any(), any(), any(), any());
		inOrder.verify(consumer).commitSync(anyMap(), any());
		container.stop();
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testRecordAckAfterStop() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setMissingTopicsFatal(false);
		final CountDownLatch latch1 = new CountDownLatch(1);
		final CountDownLatch latch2 = new CountDownLatch(1);
		MessageListener<Integer, String> messageListener = spy(
				new MessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data) {
						latch1.countDown();
						try {
							latch2.await(10, TimeUnit.SECONDS);
						}
						catch (InterruptedException e) {
							Thread.currentThread().interrupt();
						}
					}

				});

		final CountDownLatch commitLatch = new CountDownLatch(1);
		willAnswer(i -> {
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		containerProps.setShutdownTimeout(5L);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch1.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		latch2.countDown();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(messageListener, consumer);
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(messageListener).onMessage(any(ConsumerRecord.class));
		inOrder.verify(consumer).commitSync(anyMap(), any());
		verify(consumer, never()).wakeup();
	}

	@ParameterizedTest(name = "{index} AckMode.{0}")
	@EnumSource(value = AckMode.class, names = { "MANUAL", "MANUAL_IMMEDIATE" })
	@SuppressWarnings("unchecked")
	void testRecordAckMockForeignThread(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		long sleepFor = ackMode.equals(AckMode.MANUAL_IMMEDIATE) ? 20_000 : 50;
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			if (!first.getAndSet(false)) {
				try {
					Thread.sleep(sleepFor);
				}
				catch (@SuppressWarnings("unused") InterruptedException ex) {
					throw new WakeupException();
				}
			}
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setMissingTopicsFatal(false);
		final CountDownLatch latch = new CountDownLatch(2);
		final List<Acknowledgment> acks = new ArrayList<>();
		final AtomicReference<Thread> consumerThread = new AtomicReference<>();
		AcknowledgingMessageListener<Integer, String> messageListener = spy(
				new AcknowledgingMessageListener<Integer, String>() { // Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data, Acknowledgment acknowledgment) {
						acks.add(acknowledgment);
						consumerThread.set(Thread.currentThread());
						latch.countDown();
						if (latch.getCount() == 0) {
							records.clear();
						}
					}

				});
		willAnswer(inv -> {
			consumerThread.get().interrupt();
			return null;
		}).given(consumer).wakeup();

		final CountDownLatch commitLatch = new CountDownLatch(1);
		final AtomicReference<Thread> commitThread = new AtomicReference<>();
		willAnswer(i -> {
					commitThread.set(Thread.currentThread());
					commitLatch.countDown();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		long t1 = System.currentTimeMillis();
		acks.get(1).acknowledge();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(messageListener, consumer);
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(messageListener, times(2)).onMessage(any(ConsumerRecord.class), any(Acknowledgment.class));
		inOrder.verify(consumer).commitSync(anyMap(), any());
		container.stop();
		assertThat(commitThread.get()).isSameAs(consumerThread.get());
		assertThat(System.currentTimeMillis() - t1).isLessThan(15_000);
	}

	@SuppressWarnings("unchecked")
	@Test
	public void testNonResponsiveConsumerEvent() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq(""), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		final CountDownLatch deadLatch = new CountDownLatch(1);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			deadLatch.await(10, TimeUnit.SECONDS);
			throw new WakeupException();
		});
		willAnswer(i -> {
			deadLatch.countDown();
			return null;
		}).given(consumer).wakeup();
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setNoPollThreshold(2.0f);
		containerProps.setPollTimeout(10);
		containerProps.setMonitorInterval(1);
		containerProps.setMessageListener(mock(MessageListener.class));
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		final CountDownLatch latch = new CountDownLatch(1);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof NonResponsiveConsumerEvent) {
				latch.countDown();
			}
		});
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	public void testNonResponsiveConsumerEventNotIssuedWithActiveConsumer() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(isNull(), eq(""), isNull(), any())).willReturn(consumer);
		ConsumerRecords records = new ConsumerRecords(Collections.emptyMap(), Map.of());
		CountDownLatch latch = new CountDownLatch(20);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(100);
			latch.countDown();
			return records;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setNoPollThreshold(5.0f);
		containerProps.setPollTimeout(100);
		containerProps.setMonitorInterval(1);
		containerProps.setMessageListener(mock(MessageListener.class));
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		final AtomicInteger eventCounter = new AtomicInteger();
		container.setApplicationEventPublisher(e -> {
			if (e instanceof NonResponsiveConsumerEvent) {
				eventCounter.incrementAndGet();
			}
		});
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(eventCounter.get()).isEqualTo(0);
	}

	@Test
	public void testBatchAck() throws Exception {
		logger.info("Start batch ack");

		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test6", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic7);
		containerProps.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("batch ack: " + message);
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);

		CountDownLatch stubbingComplete = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete);
		container.setBeanName("testBatchAcks");
		container.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container);
		final CountDownLatch firstBatchLatch = new CountDownLatch(1);
		final CountDownLatch latch = new CountDownLatch(2);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
				if (entry.getValue().offset() == 2) {
					firstBatchLatch.countDown();
				}
			}
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 2) {
						latch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete.countDown();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic7);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();

		assertThat(firstBatchLatch.await(9, TimeUnit.SECONDS)).isTrue();

		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic7, 0), new TopicPartition(topic7, 1)));
		assertThat(consumer.position(new TopicPartition(topic7, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic7, 1))).isEqualTo(2);
		container.stop();
		consumer.close();
		logger.info("Stop batch ack");
	}

	@Test
	public void testBatchListener() throws Exception {
		logger.info("Start batch listener");

		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test8", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic8);
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) messages -> {
			logger.info("batch listener: " + messages);
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);

		CountDownLatch stubbingComplete = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete);
		container.setBeanName("testBatchListener");
		container.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container);
		final CountDownLatch firstBatchLatch = new CountDownLatch(1);
		final CountDownLatch latch = new CountDownLatch(2);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
				if (entry.getValue().offset() == 2) {
					firstBatchLatch.countDown();
				}
			}
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 2) {
						latch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete.countDown();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic8);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();

		assertThat(firstBatchLatch.await(9, TimeUnit.SECONDS)).isTrue();

		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic8, 0), new TopicPartition(topic8, 1)));
		assertThat(consumer.position(new TopicPartition(topic8, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic8, 1))).isEqualTo(2);
		container.stop();
		consumer.close();
		logger.info("Stop batch listener");
	}

	@Test
	public void testBatchListenerManual() throws Exception {
		logger.info("Start batch listener manual");

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic9);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();

		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test9", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic9);
		final CountDownLatch latch = new CountDownLatch(4);
		containerProps.setMessageListener((BatchAcknowledgingMessageListener<Integer, String>) (messages, ack) -> {
			logger.info("batch listener manual: " + messages);
			for (int i = 0; i < messages.size(); i++) {
				latch.countDown();
			}
			ack.acknowledge();
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.MANUAL_IMMEDIATE);
		containerProps.setPollTimeout(100);

		CountDownLatch stubbingComplete = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete);
		container.setBeanName("testBatchListenerManual");
		container.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container);
		final CountDownLatch commitLatch = new CountDownLatch(2);
		AtomicBoolean smallOffsetCommitted = new AtomicBoolean(false);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 1) {
						smallOffsetCommitted.set(true);
					}
					else if (entry.getValue().offset() == 2) {
						commitLatch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete.countDown();

		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(smallOffsetCommitted.get()).isFalse();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic9, 0), new TopicPartition(topic9, 1)));
		assertThat(consumer.position(new TopicPartition(topic9, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic9, 1))).isEqualTo(2);
		container.stop();
		consumer.close();
		logger.info("Stop batch listener manual");
	}

	@Test
	public void testBatchListenerErrors() throws Exception {
		logger.info("Start batch listener errors");

		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test9", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic10);
		containerProps.setMessageListener((BatchMessageListener<Integer, String>) messages -> {
			logger.info("batch listener errors: " + messages);
			throw new RuntimeException("intentional");
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);
		final CountDownLatch latch = new CountDownLatch(4);

		CountDownLatch stubbingComplete = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete);
		container.setBeanName("testBatchListenerErrors");
		container.setCommonErrorHandler(new CommonErrorHandler() {

			@Override
			public void handleBatch(Exception thrownException, ConsumerRecords<?, ?> data, Consumer<?, ?> consumer,
					MessageListenerContainer container, Runnable invokeListener) {

				data.forEach(rec -> latch.countDown());
			}

		});
		container.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container);
		final CountDownLatch commitLatch = new CountDownLatch(2);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 2) {
						commitLatch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete.countDown();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic10);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();

		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(60, TimeUnit.SECONDS)).isTrue();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic10, 0), new TopicPartition(topic10, 1)));
		assertThat(consumer.position(new TopicPartition(topic10, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic10, 1))).isEqualTo(2);
		container.stop();
		consumer.close();
		logger.info("Stop batch listener errors");
	}

	@SuppressWarnings({ "unchecked"})
	@Test
	public void testBatchListenerAckAfterRecoveryMock() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setMissingTopicsFatal(false);
		final CountDownLatch latch = new CountDownLatch(1);
		BatchMessageListener<Integer, String> messageListener = spy(
				new BatchMessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(List<ConsumerRecord<Integer, String>> data) {
						latch.countDown();
						throw new IllegalStateException();
					}

				});

		final CountDownLatch commitLatch = new CountDownLatch(1);

		willAnswer(i -> {
					commitLatch.countDown();
					records.clear();
					return null;
				}
		).given(consumer).commitSync(anyMap(), any());

		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		CommonErrorHandler errorHandler = mock(CommonErrorHandler.class);
		given(errorHandler.isAckAfterHandle()).willReturn(true);
		given(errorHandler.seeksAfterHandling()).willReturn(true);
		container.setCommonErrorHandler(errorHandler);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(messageListener, consumer, errorHandler);
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(messageListener).onMessage(any());
		inOrder.verify(errorHandler).handleBatch(any(), any(), any(), any(), any());
		inOrder.verify(consumer).commitSync(anyMap(), any());
		container.stop();
	}

	@Test
	public void testSeekBatch() throws Exception {
		logger.info("Start seek batch seek");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test16", true);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic16);
		final CountDownLatch registerLatch = new CountDownLatch(1);
		final CountDownLatch assignedLatch = new CountDownLatch(1);
		final CountDownLatch idleLatch = new CountDownLatch(1);
		class Listener implements BatchMessageListener<Integer, String>, ConsumerSeekAware {

			@Override
			public void onMessage(List<ConsumerRecord<Integer, String>> data) {
				// empty
			}

			@Override
			public void registerSeekCallback(ConsumerSeekCallback callback) {
				registerLatch.countDown();
			}

			@Override
			public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
				callback.seekToEnd(assignments.keySet());
				callback.seekToBeginning(assignments.keySet());
				assignedLatch.countDown();
			}

			@Override
			public void onIdleContainer(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
				idleLatch.countDown();
				callback.seekToBeginning(assignments.keySet());
				callback.seekToEnd(assignments.keySet());
				assignments.forEach((tp, off) -> {
					callback.seekToBeginning(tp.topic(), tp.partition());
					callback.seekToEnd(tp.topic(), tp.partition());
					callback.seek(tp.topic(), tp.partition(), off);
				});
			}

		}

		Listener messageListener = new Listener();
		containerProps.setMessageListener(messageListener);
		containerProps.setSyncCommits(true);
		containerProps.setIdleEventInterval(10L);
		KafkaMessageListenerContainer<Integer, String> container = new KafkaMessageListenerContainer<>(cf,
				containerProps);
		container.setBeanName("testBatchSeek");
		container.start();
		assertThat(registerLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(assignedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(idleLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	private static Stream<Arguments> testSeekParameters() {
		Map<String, Object> noAutoCommit = KafkaTestUtils.consumerProps(embeddedKafka, "test15", true);
		noAutoCommit.remove(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG); // test false by default
		return Stream.of(
				Arguments.of(KafkaTestUtils.consumerProps(embeddedKafka, "test11", false), topic11, false),
				Arguments.of(KafkaTestUtils.consumerProps(embeddedKafka, "test12", true), topic12, true),
				Arguments.of(noAutoCommit, topic15, false));
	}

	@ParameterizedTest(name = "topic:{1} autocommit:{2}")
	@MethodSource("testSeekParameters")
	void testSeek(Map<String, Object> props, String topic, boolean autoCommit) throws Exception {
		logger.info("Start seek " + topic);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic);
		final AtomicReference<CountDownLatch> latch = new AtomicReference<>(new CountDownLatch(6));
		final AtomicBoolean seekInitial = new AtomicBoolean();
		final CountDownLatch idleLatch = new CountDownLatch(1);
		class Listener implements MessageListener<Integer, String>, ConsumerSeekAware {

			private ConsumerSeekCallback callback;

			private Thread registerThread;

			private Thread messageThread;

			@Override
			public void onMessage(ConsumerRecord<Integer, String> data) {
				messageThread = Thread.currentThread();
				latch.get().countDown();
				if (latch.get().getCount() == 2 && !seekInitial.get()) {
					callback.seekToEnd(topic, 0);
					callback.seekToBeginning(topic, 0);
					callback.seek(topic, 0, 1);
					callback.seek(topic, 1, 1);
				}
			}

			@Override
			public void registerSeekCallback(ConsumerSeekCallback callback) {
				this.callback = callback;
				this.registerThread = Thread.currentThread();
			}

			@Override
			public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
					ConsumerSeekCallback callback) {
				if (seekInitial.get()) {
					for (Entry<TopicPartition, Long> assignment : assignments.entrySet()) {
						callback.seek(assignment.getKey().topic(), assignment.getKey().partition(),
								assignment.getValue() - 1);
					}
				}
			}

			@Override
			public void onIdleContainer(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
				for (Entry<TopicPartition, Long> assignment : assignments.entrySet()) {
					callback.seek(assignment.getKey().topic(), assignment.getKey().partition(),
							assignment.getValue() - 1);
				}
				idleLatch.countDown();
			}

		}

		Listener messageListener = new Listener();
		containerProps.setMessageListener(messageListener);
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setIdleEventInterval(60000L);
		containerProps.setIdleBeforeDataMultiplier(1.0);

		KafkaMessageListenerContainer<Integer, String> container = new KafkaMessageListenerContainer<>(cf,
				containerProps);
		container.setBeanName("testSeek" + topic);
		container.start();
		assertThat(KafkaTestUtils.getPropertyValue(container, "listenerConsumer.autoCommit", Boolean.class))
				.isEqualTo(autoCommit);
		Consumer<?, ?> consumer = spyOnConsumer(container);
		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 0, "bar");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 0, "qux");
		template.flush();
		assertThat(latch.get().await(60, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(messageListener.registerThread).isSameAs(messageListener.messageThread);

		// Now test initial seek of assigned partitions.
		latch.set(new CountDownLatch(2));
		seekInitial.set(true);
		container.start();
		assertThat(latch.get().await(60, TimeUnit.SECONDS)).isTrue();

		// Now seek on idle
		latch.set(new CountDownLatch(2));
		seekInitial.set(true);
		container.getContainerProperties().setIdleEventInterval(100L);
		final AtomicBoolean idleEventPublished = new AtomicBoolean();
		container.setApplicationEventPublisher(new ApplicationEventPublisher() {

			@Override
			public void publishEvent(Object event) {
				// NOSONAR
			}

			@Override
			public void publishEvent(ApplicationEvent event) {
				idleEventPublished.set(true);
			}

		});
		assertThat(idleLatch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(idleEventPublished.get()).isTrue();
		assertThat(latch.get().await(60, TimeUnit.SECONDS)).isTrue();
		container.stop();
		@SuppressWarnings("unchecked")
		ArgumentCaptor<Collection<TopicPartition>> captor = ArgumentCaptor.forClass(Collection.class);
		verify(consumer).seekToBeginning(captor.capture());
		TopicPartition next = captor.getValue().iterator().next();
		assertThat(next.topic()).isEqualTo(topic);
		assertThat(next.partition()).isEqualTo(0);
		verify(consumer).seekToEnd(captor.capture());
		next = captor.getValue().iterator().next();
		assertThat(next.topic()).isEqualTo(topic);
		assertThat(next.partition()).isEqualTo(0);
		logger.info("Stop seek");
	}

	@Test
	public void testDefinedPartitions() throws Exception {
		this.logger.info("Start defined parts");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test13", false);
		TopicPartitionOffset topic1Partition0 = new TopicPartitionOffset(topic13, 0, 0L);

		CountDownLatch initialConsumersLatch = new CountDownLatch(2);

		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<Integer, String>(props) {

			@Override
			protected KafkaConsumer<Integer, String> createKafkaConsumer(Map<String, Object> configs) {
				assertThat(configs).containsKey(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);
				return new KafkaConsumer<>(props) {

					@Override
					public ConsumerRecords<Integer, String> poll(Duration timeout) {
						try {
							return super.poll(timeout);
						}
						finally {
							initialConsumersLatch.countDown();
						}
					}

				};
			}

		};

		ContainerProperties container1Props = new ContainerProperties(topic1Partition0);
		CountDownLatch latch1 = new CountDownLatch(2);
		container1Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part: " + message);
			latch1.countDown();
		});
		Properties defaultProperties = new Properties();
		defaultProperties.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "42");
		Properties consumerProperties = new Properties(defaultProperties);
		container1Props.setKafkaConsumerProperties(consumerProperties);
		CountDownLatch stubbingComplete1 = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container1 = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, container1Props), stubbingComplete1);
		container1.setBeanName("b1");
		container1.start();

		CountDownLatch stopLatch1 = new CountDownLatch(1);

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch1.countDown();
			}

		}).given(spyOnConsumer(container1))
				.commitSync(anyMap(), any());
		stubbingComplete1.countDown();

		TopicPartitionOffset topic1Partition1 = new TopicPartitionOffset(topic13, 1, 0L);
		ContainerProperties container2Props = new ContainerProperties(topic1Partition1);
		CountDownLatch latch2 = new CountDownLatch(2);
		container2Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part: " + message);
			latch2.countDown();
		});
		container2Props.setKafkaConsumerProperties(consumerProperties);
		CountDownLatch stubbingComplete2 = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container2 = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, container2Props), stubbingComplete2);
		container2.setBeanName("b2");
		container2.start();

		CountDownLatch stopLatch2 = new CountDownLatch(1);

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch2.countDown();
			}

		}).given(spyOnConsumer(container2))
				.commitSync(anyMap(), any());
		stubbingComplete2.countDown();

		assertThat(initialConsumersLatch.await(20, TimeUnit.SECONDS)).isTrue();

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic13);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 2, "bar");
		template.sendDefault(0, 0, "baz");
		template.sendDefault(1, 2, "qux");
		template.flush();

		assertThat(latch1.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(latch2.await(60, TimeUnit.SECONDS)).isTrue();

		assertThat(stopLatch1.await(60, TimeUnit.SECONDS)).isTrue();
		container1.stop();
		assertThat(stopLatch2.await(60, TimeUnit.SECONDS)).isTrue();
		container2.stop();

		cf = new DefaultKafkaConsumerFactory<>(props);
		// reset earliest
		ContainerProperties container3Props = new ContainerProperties(topic1Partition0, topic1Partition1);

		CountDownLatch latch3 = new CountDownLatch(4);
		container3Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part e: " + message);
			latch3.countDown();
		});

		final CountDownLatch listenerConsumerAvailableLatch = new CountDownLatch(1);

		final CountDownLatch listenerConsumerStartLatch = new CountDownLatch(1);

		CountDownLatch stubbingComplete3 = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> resettingContainer = spyOnContainer(
				new KafkaMessageListenerContainer<Integer, String>(cf, container3Props), stubbingComplete3);
		stubSetRunning(listenerConsumerAvailableLatch, listenerConsumerStartLatch, resettingContainer);
		resettingContainer.setBeanName("b3");

		Executors.newSingleThreadExecutor().submit(resettingContainer::start);

		CountDownLatch stopLatch3 = new CountDownLatch(1);

		assertThat(listenerConsumerAvailableLatch.await(60, TimeUnit.SECONDS)).isTrue();

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch3.countDown();
			}

		}).given(spyOnConsumer(resettingContainer))
				.commitSync(anyMap(), any());
		stubbingComplete3.countDown();

		listenerConsumerStartLatch.countDown();

		assertThat(latch3.await(60, TimeUnit.SECONDS)).isTrue();

		assertThat(stopLatch3.await(60, TimeUnit.SECONDS)).isTrue();
		resettingContainer.stop();
		assertThat(latch3.getCount()).isEqualTo(0L);

		cf = new DefaultKafkaConsumerFactory<>(props);
		// reset beginning for part 0, minus one for part 1
		topic1Partition0 = new TopicPartitionOffset(topic13, 0, -1000L);
		topic1Partition1 = new TopicPartitionOffset(topic13, 1, -1L);
		ContainerProperties container4Props = new ContainerProperties(topic1Partition0, topic1Partition1);

		CountDownLatch latch4 = new CountDownLatch(3);
		AtomicReference<String> receivedMessage = new AtomicReference<>();
		container4Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part 0, -1: " + message);
			receivedMessage.set(message.value());
			latch4.countDown();
		});

		CountDownLatch stubbingComplete4 = new CountDownLatch(1);
		resettingContainer = spyOnContainer(new KafkaMessageListenerContainer<>(cf, container4Props),
				stubbingComplete4);
		resettingContainer.setBeanName("b4");

		resettingContainer.start();

		CountDownLatch stopLatch4 = new CountDownLatch(1);

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch4.countDown();
			}

		}).given(spyOnConsumer(resettingContainer))
				.commitSync(anyMap(), any());
		stubbingComplete4.countDown();

		assertThat(latch4.await(60, TimeUnit.SECONDS)).isTrue();

		assertThat(stopLatch4.await(60, TimeUnit.SECONDS)).isTrue();
		resettingContainer.stop();
		assertThat(receivedMessage.get()).isIn("baz", "qux");
		assertThat(latch4.getCount()).isEqualTo(0L);

		// reset plus one
		template.sendDefault(0, 0, "FOO");
		template.sendDefault(1, 2, "BAR");
		template.flush();

		topic1Partition0 = new TopicPartitionOffset(topic13, 0, 1L);
		topic1Partition1 = new TopicPartitionOffset(topic13, 1, 1L);
		ContainerProperties container5Props = new ContainerProperties(topic1Partition0, topic1Partition1);

		final CountDownLatch latch5 = new CountDownLatch(4);
		final List<String> messages = new ArrayList<>();
		container5Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part 1: " + message);
			messages.add(message.value());
			latch5.countDown();
		});

		CountDownLatch stubbingComplete5 = new CountDownLatch(1);
		resettingContainer = spyOnContainer(new KafkaMessageListenerContainer<>(cf, container5Props),
				stubbingComplete5);
		resettingContainer.setBeanName("b5");
		resettingContainer.start();

		CountDownLatch stopLatch5 = new CountDownLatch(1);

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch5.countDown();
			}

		}).given(spyOnConsumer(resettingContainer))
				.commitSync(anyMap(), any());
		stubbingComplete5.countDown();

		assertThat(latch5.await(60, TimeUnit.SECONDS)).isTrue();

		assertThat(stopLatch5.await(60, TimeUnit.SECONDS)).isTrue();
		resettingContainer.stop();
		assertThat(messages).contains("baz", "qux", "FOO", "BAR");

		this.logger.info("+++++++++++++++++++++ Start relative reset");

		template.sendDefault(0, 0, "BAZ");
		template.sendDefault(1, 2, "QUX");
		template.sendDefault(0, 0, "FIZ");
		template.sendDefault(1, 2, "BUZ");
		template.flush();

		topic1Partition0 = new TopicPartitionOffset(topic13, 0, 1L, true);
		topic1Partition1 = new TopicPartitionOffset(topic13, 1, -1L, true);
		ContainerProperties container6Props = new ContainerProperties(topic1Partition0, topic1Partition1);

		final CountDownLatch latch6 = new CountDownLatch(4);
		final List<String> messages6 = new ArrayList<>();
		container6Props.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.info("defined part relative: " + message);
			messages6.add(message.value());
			latch6.countDown();
		});

		CountDownLatch stubbingComplete6 = new CountDownLatch(1);
		resettingContainer = spyOnContainer(new KafkaMessageListenerContainer<>(cf, container6Props),
				stubbingComplete6);
		resettingContainer.setBeanName("b6");
		resettingContainer.start();

		CountDownLatch stopLatch6 = new CountDownLatch(1);

		willAnswer(invocation -> {

			try {
				return invocation.callRealMethod();
			}
			finally {
				stopLatch6.countDown();
			}

		}).given(spyOnConsumer(resettingContainer))
				.commitSync(anyMap(), any());
		stubbingComplete6.countDown();

		assertThat(latch6.await(60, TimeUnit.SECONDS)).isTrue();

		assertThat(stopLatch6.await(60, TimeUnit.SECONDS)).isTrue();
		resettingContainer.stop();
		assertThat(messages6).hasSize(4);
		assertThat(messages6).contains("FIZ", "BAR", "QUX", "BUZ");

		this.logger.info("Stop auto parts");
	}

	private void stubSetRunning(final CountDownLatch listenerConsumerAvailableLatch,
			final CountDownLatch listenerConsumerStartLatch,
			KafkaMessageListenerContainer<Integer, String> resettingContainer) {
		willAnswer(invocation -> {
			listenerConsumerAvailableLatch.countDown();
			try {
				assertThat(listenerConsumerStartLatch.await(10, TimeUnit.SECONDS)).isTrue();
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException(e);
			}
			return invocation.callRealMethod();
		}).given(resettingContainer).setRunning(true);
	}

	@Test
	public void testManualAckRebalance() throws Exception {
		logger.info("Start manual ack rebalance");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test14", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic14);
		final List<AtomicInteger> counts = new ArrayList<>();
		counts.add(new AtomicInteger());
		counts.add(new AtomicInteger());
		final Acknowledgment[] pendingAcks = new Acknowledgment[2];
		containerProps.setMessageListener((AcknowledgingMessageListener<Integer, String>) (message, ack) -> {
			logger.info("manual ack: " + message);
			if (counts.get(message.partition()).incrementAndGet() < 2) {
				ack.acknowledge();
			}
			else {
				pendingAcks[message.partition()] = ack;
			}
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.MANUAL_IMMEDIATE);
		final CountDownLatch rebalanceLatch = new CountDownLatch(2);
		containerProps.setConsumerRebalanceListener(new ConsumerRebalanceListener() {

			@Override
			public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
				logger.info("manual ack: revoked " + partitions);
				partitions.forEach(p -> {
					if (pendingAcks[p.partition()] != null) {
						pendingAcks[p.partition()].acknowledge();
						pendingAcks[p.partition()] = null;
					}
				});
			}

			@Override
			public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
				logger.info("manual ack: assigned " + partitions);
				rebalanceLatch.countDown();
			}
		});

		CountDownLatch stubbingComplete1 = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container1 = spyOnContainer(
				new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete1);
		container1.setBeanName("testAckRebalance");
		container1.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container1);
		final CountDownLatch commitLatch = new CountDownLatch(2);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					if (entry.getValue().offset() == 1) {
						commitLatch.countDown();
					}
				}
			}

		}).given(containerConsumer)
				.commitSync(anyMap(), any());
		stubbingComplete1.countDown();
		ContainerTestUtils.waitForAssignment(container1, embeddedKafka.getPartitionsPerTopic());
		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic14);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 0, "baz");
		template.sendDefault(0, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();
		assertThat(commitLatch.await(60, TimeUnit.SECONDS)).isTrue();
		KafkaMessageListenerContainer<Integer, String> container2 = new KafkaMessageListenerContainer<>(cf,
				containerProps);
		container2.setBeanName("testAckRebalance2");
		container2.start();
		assertThat(rebalanceLatch.await(60, TimeUnit.SECONDS)).isTrue();
		container1.stop();
		container2.stop();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic14, 0), new TopicPartition(topic14, 1)));
		assertThat(consumer.position(new TopicPartition(topic14, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic14, 1))).isEqualTo(2);
		consumer.close();
		logger.info("Stop manual ack rebalance");
	}

	@Test
	public void testJsonSerDeConfiguredType() throws Exception {
		this.logger.info("Start JSON1");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testJson", false);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, Foo.class);
		DefaultKafkaConsumerFactory<Integer, Foo> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic1);

		final CountDownLatch latch = new CountDownLatch(1);
		final AtomicReference<ConsumerRecord<?, ?>> received = new AtomicReference<>();
		containerProps.setMessageListener((MessageListener<Integer, Foo>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("json: " + record);
			received.set(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, Foo> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testJson1");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		senderProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		senderProps.put(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, false);
		DefaultKafkaProducerFactory<Integer, Foo> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, Foo> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic1);
		template.sendDefault(0, new Foo("bar"));
		template.flush();
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get().value()).isInstanceOf(Foo.class);
		container.stop();
		pf.destroy();
		this.logger.info("Stop JSON1");
	}

	@Test
	public void testJsonSerDeWithInstanceDoesNotUseConfiguration() throws Exception {
		this.logger.info("Start JSON1a");
		Class<Foo1> consumerConfigValueDefaultType = Foo1.class;
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testJson", false);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, consumerConfigValueDefaultType);
		DefaultKafkaConsumerFactory<Integer, Foo> cf = new DefaultKafkaConsumerFactory<>(props, null, new JacksonJsonDeserializer<>(Foo.class));
		ContainerProperties containerProps = new ContainerProperties(topic24);

		final CountDownLatch latch = new CountDownLatch(1);
		final AtomicReference<ConsumerRecord<?, ?>> received = new AtomicReference<>();
		containerProps.setMessageListener((MessageListener<Integer, Foo>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("json: " + record);
			received.set(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, Foo> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testJson1a");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		senderProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		DefaultKafkaProducerFactory<Integer, Foo> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, Foo> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic24);
		template.sendDefault(0, new Foo("bar"));
		template.flush();
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get().value())
				.isInstanceOf(Foo.class)
				.isNotInstanceOf(consumerConfigValueDefaultType);
		container.stop();
		pf.destroy();
		this.logger.info("Stop JSON1a");
	}

	@Test
	public void testJsonSerDeHeaderSimpleType() throws Exception {
		this.logger.info("Start JSON2");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testJson", false);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");
		DefaultKafkaConsumerFactory<Bar, Foo> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic2);

		final CountDownLatch latch = new CountDownLatch(1);
		final AtomicReference<ConsumerRecord<?, ?>> received = new AtomicReference<>();
		containerProps.setMessageListener((MessageListener<Integer, Foo>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("json: " + record);
			received.set(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Bar, Foo> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testJson2");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		senderProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		senderProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		DefaultKafkaProducerFactory<Bar, Foo> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Bar, Foo> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic2);
		template.sendDefault(new Bar("foo"), new Foo("bar"));
		template.flush();
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get().key()).isInstanceOf(Bar.class);
		assertThat(received.get().value()).isInstanceOf(Foo.class);
		container.stop();
		pf.destroy();
		this.logger.info("Stop JSON2");
		assertThat(received.get().headers().iterator().hasNext()).isFalse();
	}

	@Test
	public void testJsonSerDeTypeMappings() throws Exception {
		this.logger.info("Start JSON3");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testJson", false);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");
		props.put(JacksonJsonDeserializer.TYPE_MAPPINGS, "foo:" + Foo1.class.getName() + " , bar:" + Bar1.class.getName());
		DefaultKafkaConsumerFactory<Integer, Foo1> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic20);

		final CountDownLatch latch = new CountDownLatch(2);
		final List<ConsumerRecord<Integer, Foo1>> received = new ArrayList<>();
		containerProps.setMessageListener((MessageListener<Integer, Foo1>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("json: " + record);
			received.add(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, Foo1> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testJson3");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		senderProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		senderProps.put(JacksonJsonSerializer.TYPE_MAPPINGS, "foo:" + Foo.class.getName() + ",bar:" + Bar.class.getName());
		DefaultKafkaProducerFactory<Integer, Foo> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, Foo> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic20);
		template.sendDefault(0, new Foo("bar"));
		template.sendDefault(0, new Bar("baz"));
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get(0).value().getClass()).isEqualTo(Foo1.class);
		assertThat(received.get(1).value().getClass()).isEqualTo(Bar1.class);
		container.stop();
		pf.destroy();
		this.logger.info("Stop JSON3");
	}

	@Test
	public void testJsonSerDeIgnoreTypeHeadersInbound() throws Exception {
		this.logger.info("Start JSON4");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testJson", false);
		props.put("spring.deserializer.value.delegate.class",
				"org.apache.kafka.common.serialization.StringDeserializer");
		ErrorHandlingDeserializer<Foo1> errorHandlingDeserializer =
				new ErrorHandlingDeserializer<>(new JacksonJsonDeserializer<>(Foo1.class, false));

		DefaultKafkaConsumerFactory<Integer, Foo1> cf = new DefaultKafkaConsumerFactory<>(props,
				new IntegerDeserializer(), errorHandlingDeserializer);
		ContainerProperties containerProps = new ContainerProperties(topic21);

		final CountDownLatch latch = new CountDownLatch(1);
		final List<ConsumerRecord<Integer, Foo1>> received = new ArrayList<>();
		containerProps.setMessageListener((MessageListener<Integer, Foo1>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("json: " + record);
			received.add(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, Foo1> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testJson4");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		senderProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		DefaultKafkaProducerFactory<Integer, Foo> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, Foo> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic21);
		template.sendDefault(0, new Foo("bar"));
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get(0).value().getClass()).isEqualTo(Foo1.class);
		container.stop();
		pf.destroy();
		this.logger.info("Stop JSON4");
	}

	@SuppressWarnings({ "unchecked", "unchecked" })
	@Test
	public void testStaticAssign() throws Exception {
		this.logger.info("Start static");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testStatic", false);

		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset(topic22, 0),
				new TopicPartitionOffset(topic22, 1));
		final CountDownLatch latch = new CountDownLatch(1);
		final List<ConsumerRecord<Integer, String>> received = new ArrayList<>();
		containerProps.setMessageListener((MessageListener<Integer, String>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("static: " + record);
			received.add(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testStatic");
		LogAccessor consumerLogger = mock(LogAccessor.class);
		List<String> log = new ArrayList<>();
		willAnswer(inv -> {
			log.add((String) ((Supplier<Object>) inv.getArgument(0)).get());
			return null;
		}).given(consumerLogger).trace(any(Supplier.class));
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
		new DirectFieldAccessor(container).setPropertyValue("listenerConsumer.logger", consumerLogger);

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic22);
		template.sendDefault(0, "bar");
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get(0).value()).isEqualTo("bar");
		container.stop();
		pf.destroy();
		this.logger.info("Stop static");
		assertThat(log).contains("[testTopic22-0@0]");
	}

	@Test
	public void testPatternAssign() throws Exception {
		this.logger.info("Start pattern");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testpattern", false);

		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(Pattern.compile(topic23 + ".*"));
		final CountDownLatch latch = new CountDownLatch(1);
		final List<ConsumerRecord<Integer, String>> received = new ArrayList<>();
		containerProps.setMessageListener((MessageListener<Integer, String>) record -> {
			KafkaMessageListenerContainerTests.this.logger.info("pattern: " + record);
			received.add(record);
			latch.countDown();
		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testpattern");
		container.start();

		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		DefaultKafkaProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic23);
		template.sendDefault(0, "bar");
		assertThat(latch.await(60, TimeUnit.SECONDS)).isTrue();
		assertThat(received.get(0).value()).isEqualTo("bar");
		container.stop();
		pf.destroy();
		this.logger.info("Stop pattern");
	}

	@Test
	public void testBadListenerType() {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testStatic", false);
		DefaultKafkaConsumerFactory<Integer, Foo1> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, Foo1> badContainer =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		assertThatIllegalStateException().isThrownBy(badContainer::start)
			.withMessageContaining("implementation must be provided");
		badContainer.setupMessageListener((GenericMessageListener<String>) data -> {
		});
		assertThat(badContainer.getAssignedPartitions()).isNull();
		badContainer.pause();
		assertThat(badContainer.isContainerPaused()).isFalse();
		assertThat(badContainer.metrics()).isEqualTo(Collections.emptyMap());
		assertThatIllegalArgumentException().isThrownBy(badContainer::start)
			.withMessageContaining("Listener must be");
		assertThat(badContainer.toString()).contains("none assigned");

	}

	@Test
	public void testBadAckMode() {
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "testStatic", true);
		DefaultKafkaConsumerFactory<Integer, Foo1> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setMissingTopicsFatal(false);
		containerProps.setAckMode(AckMode.MANUAL);
		KafkaMessageListenerContainer<Integer, Foo1> badContainer =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		badContainer.setupMessageListener((MessageListener<String, String>) m -> {
		});
		assertThatIllegalStateException().isThrownBy(badContainer::start)
			.withMessageContaining("Consumer cannot be configured for auto commit for ackMode");

	}

	@Test
	public void testRebalanceAfterFailedRecord() throws Exception {
		logger.info("Start rebalance after failed record");
		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test18", false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic18);
		final List<AtomicInteger> counts = new ArrayList<>();
		counts.add(new AtomicInteger());
		counts.add(new AtomicInteger());
		containerProps.setMessageListener(new MessageListener<Integer, String>() {

			@Override
			public void onMessage(ConsumerRecord<Integer, String> message) {
				// The 1st message per partition fails
				if (counts.get(message.partition()).incrementAndGet() < 2) {
					throw new RuntimeException("Failure wile processing message");
				}
			}
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.RECORD);
		final CountDownLatch rebalanceLatch = new CountDownLatch(2);
		containerProps.setConsumerRebalanceListener(new ConsumerRebalanceListener() {

			@Override
			public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
			}

			@Override
			public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
				logger.info("manual ack: assigned " + partitions);
				rebalanceLatch.countDown();
			}
		});

		CountDownLatch stubbingComplete1 = new CountDownLatch(1);
		KafkaMessageListenerContainer<Integer, String> container1 =
				spyOnContainer(new KafkaMessageListenerContainer<>(cf, containerProps), stubbingComplete1);
		container1.setBeanName("testRebalanceAfterFailedRecord");
		container1.start();
		Consumer<?, ?> containerConsumer = spyOnConsumer(container1);
		final CountDownLatch commitLatch = new CountDownLatch(2);
		willAnswer(invocation -> {

			Map<TopicPartition, OffsetAndMetadata> map = invocation.getArgument(0);
			try {
				return invocation.callRealMethod();
			}
			finally {
				for (Entry<TopicPartition, OffsetAndMetadata> entry : map.entrySet()) {
					// Decrement when the last (successful) has been committed
					if (entry.getValue().offset() == 2) {
						commitLatch.countDown();
					}
				}
			}

		}).given(containerConsumer).commitSync(anyMap(), any());
		stubbingComplete1.countDown();
		ContainerTestUtils.waitForAssignment(container1, embeddedKafka.getPartitionsPerTopic());

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic18);
		template.sendDefault(0, 0, "foo");
		template.sendDefault(1, 0, "baz");
		template.sendDefault(0, 0, "bar");
		template.sendDefault(1, 0, "qux");
		template.flush();

		// Wait until both partitions have committed offset 2 (i.e. the last message)
		assertThat(commitLatch.await(30, TimeUnit.SECONDS)).isTrue();

		// Start a 2nd consumer, triggering a rebalance
		KafkaMessageListenerContainer<Integer, String> container2 =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container2.setBeanName("testRebalanceAfterFailedRecord2");
		container2.start();
		// Wait until both consumers have finished rebalancing
		assertThat(rebalanceLatch.await(60, TimeUnit.SECONDS)).isTrue();

		// Stop both consumers
		container1.stop();
		container2.stop();
		Consumer<Integer, String> consumer = cf.createConsumer();
		consumer.assign(Arrays.asList(new TopicPartition(topic18, 0), new TopicPartition(topic18, 1)));

		// Verify that offset of both partitions is the highest committed offset
		assertThat(consumer.position(new TopicPartition(topic18, 0))).isEqualTo(2);
		assertThat(consumer.position(new TopicPartition(topic18, 1))).isEqualTo(2);
		consumer.close();
		logger.info("Stop rebalance after failed record");
	}

	@Test
	void enforceRebalanceOnTheConsumer() throws Exception {
		ConsumerFactory<Integer, String> cf = mock();
		ContainerProperties containerProps = new ContainerProperties("enforce-rebalance-test-topic");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setIdleBetweenPolls(10000L);

		Consumer<Integer, String> consumer = mock();
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);

		CountDownLatch enforceRebalanceLatch = new CountDownLatch(1);
		containerProps.setMessageListener((MessageListener<Object, Object>) data -> {
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		willAnswer(i -> {
			enforceRebalanceLatch.countDown();
			container.stop();
			return null;
		}).given(consumer).enforceRebalance(any());

		container.start();
		container.enforceRebalance();
		assertThat(enforceRebalanceLatch.await(10, TimeUnit.SECONDS)).isTrue();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void testPauseResumeAndConsumerSeekAware() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new LinkedHashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		records.put(new TopicPartition("foo", 1), Arrays.asList(
				new ConsumerRecord<>("foo", 1, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 1, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		AtomicBoolean rebalance = new AtomicBoolean(true);
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		final CountDownLatch seekLatch = new CountDownLatch(7);
		willAnswer(i -> {
			seekLatch.countDown();
			return null;
		}).given(consumer).seekToEnd(any());
		given(consumer.assignment()).willReturn(records.keySet());
		final CountDownLatch pauseLatch1 = new CountDownLatch(2); // consumer, event publisher
		final CountDownLatch pauseLatch2 = new CountDownLatch(2); // consumer, consumer
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		willAnswer(i -> {
			pausedParts.addAll(i.getArgument(0));
			pauseLatch1.countDown();
			pauseLatch2.countDown();
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		CountDownLatch pollWhilePausedLatch = new CountDownLatch(2);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			if (pauseLatch1.getCount() == 0) {
				pollWhilePausedLatch.countDown();
			}
			if (rebalance.getAndSet(false)) {
				rebal.get().onPartitionsRevoked(Collections.emptyList());
				rebal.get().onPartitionsAssigned(records.keySet());
			}
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		final CountDownLatch resumeLatch = new CountDownLatch(2);
		willAnswer(i -> {
			pausedParts.removeAll(i.getArgument(0));
			resumeLatch.countDown();
			return null;
		}).given(consumer).resume(any());
		willAnswer(invoc -> {
			rebal.set(invoc.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		class Listener extends AbstractConsumerSeekAware implements MessageListener<String, String> {

			@Override
			public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
				super.onPartitionsAssigned(assignments, callback);
				callback.seekToEnd(assignments.keySet());
				assignments.keySet().forEach(tp -> callback.seekToEnd(tp.topic(), tp.partition()));
				callback.seekToBeginning(assignments.keySet());
				assignments.keySet().forEach(tp -> callback.seekToBeginning(tp.topic(), tp.partition()));
			}

			@Override
			public void onMessage(ConsumerRecord<String, String> data) {
				if (data.partition() == 0 && data.offset() == 0) {
					TopicPartition topicPartition = new TopicPartition(data.topic(), data.partition());
					final List<ConsumerSeekCallback> seekCallbacksFor = getSeekCallbacksFor(topicPartition);
					assertThat(seekCallbacksFor).isNotEmpty();
					seekCallbacksFor.forEach(callback -> {
						callback.seekToBeginning(records.keySet());
						Iterator<TopicPartition> iterator = records.keySet().iterator();
						callback.seekToBeginning(Collections.singletonList(iterator.next()));
						callback.seekToBeginning(Collections.singletonList(iterator.next()));
						callback.seekToEnd(records.keySet());
						iterator = records.keySet().iterator();
						callback.seekToEnd(Collections.singletonList(iterator.next()));
						callback.seekToEnd(Collections.singletonList(iterator.next()));
					});
				}
			}

		}

		Listener messageListener = new Listener();
		containerProps.setMessageListener(messageListener);
		containerProps.setMissingTopicsFatal(false);
		Properties consumerProps = new Properties();
		consumerProps.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "42000");
		containerProps.setKafkaConsumerProperties(consumerProps);
		containerProps.setSyncCommitTimeout(Duration.ofSeconds(41)); // wins
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		CountDownLatch stopLatch = new CountDownLatch(1);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerPausedEvent) {
				pauseLatch1.countDown();
			}
			else if (e instanceof ConsumerResumedEvent) {
				resumeLatch.countDown();
			}
			else if (e instanceof ConsumerStoppedEvent) {
				stopLatch.countDown();
			}
		});
		container.start();
		assertThat(seekLatch.await(10, TimeUnit.SECONDS)).isTrue();
		InOrder inOrder = inOrder(consumer);
		inOrder.verify(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(41)));

		// seeks performed directly during assignment
		inOrder.verify(consumer).seekToEnd(records.keySet());
		Iterator<TopicPartition> iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToBeginning(records.keySet());
		iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));

		// seeks performed after calls to listener and commits - seeks done individually, even when collection
		inOrder.verify(consumer, times(4)).commitSync(anyMap(), eq(Duration.ofSeconds(41)));
		iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));
		iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToBeginning(Collections.singletonList(iterator.next()));
		iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		iterator = records.keySet().iterator();
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		inOrder.verify(consumer).seekToEnd(Collections.singletonList(iterator.next()));
		assertThat(container.isContainerPaused()).isFalse();
		container.pause();
		assertThat(container.isPauseRequested()).isTrue();
		assertThat(pauseLatch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isContainerPaused()).isTrue();
		assertThat(pollWhilePausedLatch.await(10, TimeUnit.SECONDS)).isTrue();
		verify(consumer, never()).resume(any());
		rebalance.set(true); // force a re-pause
		assertThat(pauseLatch2.await(10, TimeUnit.SECONDS)).isTrue();
		container.resume();
		assertThat(resumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(stopLatch.await(10, TimeUnit.SECONDS)).isTrue();
		verify(consumer, times(6)).commitSync(anyMap(), eq(Duration.ofSeconds(41)));
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void dontResumePausedPartition() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.assignment()).willReturn(Set.of(new TopicPartition("foo", 0), new TopicPartition("foo", 1)));
		final CountDownLatch pauseLatch1 = new CountDownLatch(1);
		final CountDownLatch pauseLatch2 = new CountDownLatch(2);
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		willAnswer(i -> {
			pausedParts.addAll(i.getArgument(0));
			pauseLatch1.countDown();
			pauseLatch2.countDown();
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return emptyRecords;
		});
		final CountDownLatch resumeLatch = new CountDownLatch(1);
		willAnswer(i -> {
			pausedParts.removeAll(i.getArgument(0));
			resumeLatch.countDown();
			return null;
		}).given(consumer).resume(any());
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0),
				new TopicPartitionOffset("foo", 1));
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener<?, ?>) rec -> { });
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		InOrder inOrder = inOrder(consumer);
		container.pausePartition(new TopicPartition("foo", 1));
		assertThat(pauseLatch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(1);
		container.pause();
		assertThat(pauseLatch2.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(2);
		container.resume();
		assertThat(resumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(1);
		container.stop();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void pausePartitionWhileContainerPaused() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		TopicPartition tp0 = new TopicPartition("foo", 0);
		TopicPartition tp1 = new TopicPartition("foo", 1);
		given(consumer.assignment()).willReturn(Set.of(tp0, tp1));
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		willAnswer(i -> {
			pausedParts.addAll(i.getArgument(0));
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		AtomicInteger polls = new AtomicInteger();
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			polls.incrementAndGet();
			return emptyRecords;
		});
		List<Collection<TopicPartition>> resumed = new CopyOnWriteArrayList<>();
		final CountDownLatch resumeLatch = new CountDownLatch(1);
		willAnswer(i -> {
			Collection<TopicPartition> partitions = new ArrayList<>(i.getArgument(0));
			pausedParts.removeAll(partitions);
			resumed.add(partitions);
			resumeLatch.countDown();
			return null;
		}).given(consumer).resume(any());
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0),
				new TopicPartitionOffset("foo", 1));
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener<?, ?>) rec -> { });
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		List<ConsumerResumedEvent> resumedEvents = new CopyOnWriteArrayList<>();
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerResumedEvent event) {
				resumedEvents.add(event);
			}
		});
		container.start();
		container.pause();
		await().until(container::isContainerPaused);
		assertThat(pausedParts).containsExactlyInAnyOrder(tp0, tp1);

		container.pausePartition(tp1);
		int pollsBeforePausePartition = polls.get();
		await().until(() -> polls.get() > pollsBeforePausePartition + 2);
		assertThat(container.isPartitionPauseRequested(tp1)).isTrue();
		assertThat(container.isPartitionPaused(tp1)).isTrue();

		container.resume();
		assertThat(resumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(resumed.get(0)).containsExactly(tp0);
		await().untilAsserted(() -> assertThat(resumedEvents).singleElement()
				.satisfies(event -> assertThat(event.getPartitions()).containsExactly(tp0)));
		assertThat(pausedParts).containsExactly(tp1);
		assertThat(container.isPartitionPaused(tp1)).isTrue();
		container.stop();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void pausePartitionAndResumeContainerInSamePoll() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		TopicPartition tp0 = new TopicPartition("foo", 0);
		TopicPartition tp1 = new TopicPartition("foo", 1);
		given(consumer.assignment()).willReturn(Set.of(tp0, tp1));
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		willAnswer(i -> {
			pausedParts.addAll(i.getArgument(0));
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		AtomicReference<KafkaMessageListenerContainer<Integer, String>> containerRef = new AtomicReference<>();
		AtomicBoolean requestInPoll = new AtomicBoolean();
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			if (requestInPoll.compareAndSet(true, false)) {
				containerRef.get().pausePartition(tp1);
				containerRef.get().resume();
			}
			return emptyRecords;
		});
		List<Collection<TopicPartition>> resumed = new CopyOnWriteArrayList<>();
		final CountDownLatch resumeLatch = new CountDownLatch(1);
		willAnswer(i -> {
			Collection<TopicPartition> partitions = new ArrayList<>(i.getArgument(0));
			pausedParts.removeAll(partitions);
			resumed.add(partitions);
			resumeLatch.countDown();
			return null;
		}).given(consumer).resume(any());
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0),
				new TopicPartitionOffset("foo", 1));
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener<?, ?>) rec -> { });
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		containerRef.set(container);
		container.start();
		container.pause();
		await().until(container::isContainerPaused);

		requestInPoll.set(true);
		assertThat(resumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(resumed.get(0)).containsExactly(tp0);
		await().until(() -> container.isPartitionPaused(tp1));
		assertThat(pausedParts).containsExactly(tp1);
		container.stop();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void rePausePartitionAfterRebalance() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		AtomicBoolean first = new AtomicBoolean(true);
		TopicPartition tp0 = new TopicPartition("foo", 0);
		TopicPartition tp1 = new TopicPartition("foo", 1);
		given(consumer.assignment()).willReturn(Set.of(tp0, tp1));
		final CountDownLatch pauseLatch1 = new CountDownLatch(1);
		final CountDownLatch suspendConsumerThread = new CountDownLatch(1);
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		Thread testThread = Thread.currentThread();
		AtomicBoolean paused = new AtomicBoolean();
		willAnswer(i -> {
			pausedParts.clear();
			pausedParts.addAll(i.getArgument(0));
			if (!Thread.currentThread().equals(testThread)) {
				paused.set(true);
			}
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		CountDownLatch firstPoll = new CountDownLatch(1);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			if (paused.get()) {
				pauseLatch1.countDown();
				// hold up the consumer thread while we revoke/assign partitions on the test thread
				suspendConsumerThread.await(10, TimeUnit.SECONDS);
			}
			firstPoll.countDown();
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		Collection<String> foos = new ArrayList<>();
		foos.add("foo");
		willAnswer(inv -> {
			rebal.set(inv.getArgument(1));
			rebal.get().onPartitionsAssigned(Set.of(tp0, tp1));
			return null;
		}).given(consumer).subscribe(eq(foos), any(ConsumerRebalanceListener.class));
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener<?, ?>) rec -> { });
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(firstPoll.await(10, TimeUnit.SECONDS)).isNotNull();
		container.pausePartition(tp0);
		container.pausePartition(tp1);
		assertThat(pauseLatch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(2)
				.contains(tp0, tp1);
		rebal.get().onPartitionsRevoked(Set.of(tp0, tp1));
		rebal.get().onPartitionsAssigned(Collections.singleton(tp0));
		assertThat(pausedParts).hasSize(1)
				.contains(tp0);
		assertThat(container).extracting("listenerConsumer")
				.extracting("pausedPartitions")
				.asInstanceOf(InstanceOfAssertFactories.collection(TopicPartition.class))
				.hasSize(1)
				.contains(tp0);
		assertThat(container)
				.extracting("pauseRequestedPartitions")
				.asInstanceOf(InstanceOfAssertFactories.collection(TopicPartition.class))
				.hasSize(2)
				.contains(tp0, tp1);
		suspendConsumerThread.countDown();
		container.stop();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void resumePartitionAfterRevokeAndReAssign() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		TopicPartition tp0 = new TopicPartition("foo", 0);
		TopicPartition tp1 = new TopicPartition("foo", 1);
		given(consumer.assignment()).willReturn(Set.of(tp0, tp1));
		final CountDownLatch pauseLatch1 = new CountDownLatch(1);
		final CountDownLatch suspendConsumerThread = new CountDownLatch(1);
		Set<TopicPartition> pausedParts = ConcurrentHashMap.newKeySet();
		Thread testThread = Thread.currentThread();
		AtomicBoolean paused = new AtomicBoolean();
		willAnswer(i -> {
			pausedParts.clear();
			pausedParts.addAll(i.getArgument(0));
			if (!Thread.currentThread().equals(testThread)) {
				paused.set(true);
			}
			return null;
		}).given(consumer).pause(any());
		given(consumer.paused()).willReturn(pausedParts);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			if (paused.get()) {
				pauseLatch1.countDown();
				// hold up the consumer thread while we revoke/assign partitions on the test thread
				suspendConsumerThread.await(10, TimeUnit.SECONDS);
			}
			Thread.sleep(50);
			return ConsumerRecords.empty();
		});
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		Collection<String> foos = new ArrayList<>();
		foos.add("foo");
		willAnswer(inv -> {
			rebal.set(inv.getArgument(1));
			rebal.get().onPartitionsAssigned(Set.of(tp0, tp1));
			return null;
		}).given(consumer).subscribe(eq(foos), any(ConsumerRebalanceListener.class));
		final CountDownLatch resumeLatch = new CountDownLatch(1);
		willAnswer(i -> {
			pausedParts.removeAll(i.getArgument(0));
			resumeLatch.countDown();
			return null;
		}).given(consumer).resume(any());
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener<?, ?>) rec -> { });
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		container.pausePartition(tp0);
		container.pausePartition(tp1);
		assertThat(pauseLatch1.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(2)
				.contains(tp0, tp1);
		rebal.get().onPartitionsRevoked(Set.of(tp0, tp1));
		rebal.get().onPartitionsAssigned(Collections.singleton(tp0));
		rebal.get().onPartitionsRevoked(Set.of(tp0));
		rebal.get().onPartitionsAssigned(Set.of(tp0, tp1));
		assertThat(pausedParts).hasSize(2)
				.contains(tp0, tp1);
		assertThat(container).extracting("listenerConsumer")
				.extracting("pausedPartitions")
				.asInstanceOf(InstanceOfAssertFactories.collection(TopicPartition.class))
				.hasSize(2)
				.contains(tp0, tp1);
		assertThat(container)
				.extracting("pauseRequestedPartitions")
				.asInstanceOf(InstanceOfAssertFactories.collection(TopicPartition.class))
				.hasSize(2)
				.contains(tp0, tp1);
		container.resumePartition(tp0);
		container.resumePartition(tp1);
		suspendConsumerThread.countDown();
		assertThat(resumeLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pausedParts).hasSize(0);
		ArgumentCaptor<List<TopicPartition>> resumed = ArgumentCaptor.forClass(List.class);
		verify(consumer).resume(resumed.capture());
		assertThat(resumed.getValue()).contains(tp0, tp1);
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	public void testInitialSeek() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		final CountDownLatch latch = new CountDownLatch(1);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			latch.countDown();
			Thread.sleep(50);
			return emptyRecords;
		});

		Map<TopicPartition, OffsetAndTimestamp> offsets = new HashMap<>();
		offsets.put(new TopicPartition("foo", 6), new OffsetAndTimestamp(42L, 1234L));
		offsets.put(new TopicPartition("foo", 7), null);
		given(consumer.offsetsForTimes(any())).willReturn(offsets);
		ContainerProperties containerProps = new ContainerProperties(
				new TopicPartitionOffset("foo", 0, SeekPosition.BEGINNING),
				new TopicPartitionOffset("foo", 1, SeekPosition.END),
				new TopicPartitionOffset("foo", 2, 0L),
				new TopicPartitionOffset("foo", 3, Long.MAX_VALUE),
				new TopicPartitionOffset("foo", 4, SeekPosition.BEGINNING),
				new TopicPartitionOffset("foo", 5, SeekPosition.END),
				new TopicPartitionOffset("foo", 6, 1234L, SeekPosition.TIMESTAMP),
				new TopicPartitionOffset("foo", 7, 1234L, SeekPosition.TIMESTAMP));
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");

		Map<TopicPartition, Long> assigned = new HashMap<>();
		class Listener extends AbstractConsumerSeekAware implements MessageListener {

			@Override
			public void onMessage(Object data) {
			}

			@Override
			public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
				assigned.putAll(assignments);
			}

		}

		containerProps.setMessageListener(new Listener());
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		ArgumentCaptor<Collection<TopicPartition>> captor = ArgumentCaptor.forClass(Collection.class);
		verify(consumer).seekToBeginning(captor.capture());
		assertThat(captor.getValue())
				.isEqualTo(new HashSet<>(Arrays.asList(new TopicPartition("foo", 0), new TopicPartition("foo", 4))));
		verify(consumer).seekToEnd(captor.capture());
		assertThat(captor.getValue())
				.isEqualTo(new HashSet<>(Arrays.asList(new TopicPartition("foo", 1), new TopicPartition("foo", 5),
						new TopicPartition("foo", 7))));
		verify(consumer).seek(new TopicPartition("foo", 2), 0L);
		verify(consumer).seek(new TopicPartition("foo", 3), Long.MAX_VALUE);
		verify(consumer).seek(new TopicPartition("foo", 6), 42L);
		container.stop();
		assertThat(assigned).hasSize(8);
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	public void testIdleEarlyExit() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		final CountDownLatch latch = new CountDownLatch(1);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			latch.countDown();
			Thread.sleep(50);
			return emptyRecords;
		});
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		containerProps.setMissingTopicsFatal(false);
		containerProps.setIdleBetweenPolls(60_000L);
		containerProps.setShutdownTimeout(20_000);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		new DirectFieldAccessor(container).setPropertyValue("listenerConsumer.assignedPartitions",
				List.of(new TopicPartition("foo", 0)));
		Thread.sleep(500);
		long t1 = System.currentTimeMillis();
		container.stop();
		assertThat(System.currentTimeMillis() - t1).isLessThan(10_000L);
	}

	@Test
	public void testExceptionWhenCommitAfterRebalance() throws Exception {
		final CountDownLatch rebalanceLatch = new CountDownLatch(2);
		final CountDownLatch consumeFirstLatch = new CountDownLatch(1);
		final CountDownLatch consumeLatch = new CountDownLatch(2);

		Map<String, Object> props = KafkaTestUtils.consumerProps(embeddedKafka, "test19", false);
		props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 3_000);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(props);
		ContainerProperties containerProps = new ContainerProperties(topic19);
		containerProps.setMessageListener((MessageListener<Integer, String>) message -> {
			logger.warn("listener: " + message);
			consumeFirstLatch.countDown();
			if (consumeLatch.getCount() > 1) {
				try {
					Thread.sleep(5_000);
				}
				catch (InterruptedException e1) {
					Thread.currentThread().interrupt();
				}
			}
			consumeLatch.countDown();
		});
		containerProps.setSyncCommits(true);
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setPollTimeout(100);

		Map<String, Object> senderProps = KafkaTestUtils.producerProps(embeddedKafka);
		ProducerFactory<Integer, String> pf = new DefaultKafkaProducerFactory<>(senderProps);
		KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
		template.setDefaultTopic(topic19);

		containerProps.setConsumerRebalanceListener(new ConsumerRebalanceListener() {

			@Override
			public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
			}

			@Override
			public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
				logger.warn("rebalance occurred.");
				rebalanceLatch.countDown();
			}
		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBeanName("testContainerException");
		container.start();
		ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
		template.sendDefault(0, 0, "a");
		assertThat(consumeFirstLatch.await(60, TimeUnit.SECONDS)).isTrue();
		// should be rebalanced and consume again
		boolean rebalancedForTooLongBetweenPolls = rebalanceLatch.await(60, TimeUnit.SECONDS);
		int n = 0;
		while (!rebalancedForTooLongBetweenPolls & n++ < 3) {
			// try a few times in case the rebalance was delayed
			template.sendDefault(0, 0, "a");
			rebalancedForTooLongBetweenPolls = rebalanceLatch.await(60, TimeUnit.SECONDS);
		}
		if (!rebalancedForTooLongBetweenPolls) {
			logger.error("Rebalance did not occur - perhaps the CI server is too busy, don't fail the test");
		}
		assertThat(consumeLatch.await(60, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@ParameterizedTest
	@EnumSource(value = AckMode.class, names = { "COUNT", "COUNT_TIME" })
	public void testAckModeCount(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		TopicPartition topicPartition = new TopicPartition("foo", 0);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records1 = new HashMap<>();
		records1.put(topicPartition, Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(7)),
				new ConsumerRecord<>("foo", 0, 1L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bar", new RecordHeaders(), Optional.of(8))));
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records2 = new HashMap<>();
		records2.put(topicPartition, Arrays.asList(
				new ConsumerRecord<>("foo", 0, 2L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "baz", new RecordHeaders(), Optional.of(9)),
				new ConsumerRecord<>("foo", 0, 3L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "qux", new RecordHeaders(), Optional.of(10)))); // commit (3 = 3)
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records3 = new HashMap<>();
		records3.put(topicPartition, Arrays.asList(
				new ConsumerRecord<>("foo", 0, 4L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "fiz", new RecordHeaders(), Optional.of(11)),
				new ConsumerRecord<>("foo", 0, 5L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "buz", new RecordHeaders(), Optional.of(12)), // commit (3 = 3)
				new ConsumerRecord<>("foo", 0, 6L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bif", new RecordHeaders(), Optional.of(13)))); // Commit at next empty poll.
		ConsumerRecords<Integer, String> consumerRecords1 = new ConsumerRecords<>(records1, Map.of());
		ConsumerRecords<Integer, String> consumerRecords2 = new ConsumerRecords<>(records2, Map.of());
		ConsumerRecords<Integer, String> consumerRecords3 = new ConsumerRecords<>(records3, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicInteger which = new AtomicInteger();
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			int recordsToUse = which.incrementAndGet();
			return switch (recordsToUse) {
				case 1 -> consumerRecords1;
				case 2 -> consumerRecords2;
				case 3 -> consumerRecords3;
				default -> emptyRecords;
			};
		});
		final CountDownLatch commitLatch = new CountDownLatch(3);
		willAnswer(i -> {
			commitLatch.countDown();
			return null;
		}).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(42)));
		given(consumer.assignment()).willReturn(records1.keySet());
		TopicPartitionOffset[] topicPartitionOffset = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartitionOffset);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAckTime(60000);
		containerProps.setAckCount(3);
		containerProps.setClientId("clientId");
		containerProps.setMissingTopicsFatal(false);
		AtomicInteger recordCount = new AtomicInteger();
		containerProps.setMessageListener((MessageListener) r -> {
			recordCount.incrementAndGet();
		});
		Properties consumerProps = new Properties();
		consumerProps.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "42000"); // wins
		containerProps.setKafkaConsumerProperties(consumerProps);
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(recordCount.get()).isEqualTo(7);
		verify(consumer).commitSync(
				Collections.singletonMap(topicPartition, new OffsetAndMetadata(3L, Optional.of(9), "")),
				Duration.ofSeconds(42));
		verify(consumer).commitSync(
				Collections.singletonMap(topicPartition, new OffsetAndMetadata(6L, Optional.of(12), "")),
				Duration.ofSeconds(42));
		verify(consumer).commitSync(
				Collections.singletonMap(topicPartition, new OffsetAndMetadata(7L, Optional.of(13), "")),
				Duration.ofSeconds(42));
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@ParameterizedTest
	@EnumSource(value = AckMode.class, names = { "TIME", "COUNT_TIME" })
	public void testAckModeCountTimeCommitsWhenTimeElapsed(AckMode ackMode) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		TopicPartition topicPartition = new TopicPartition("foo", 0);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(topicPartition, Collections.singletonList(
				new ConsumerRecord<>("foo", 0, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(7))));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		final CountDownLatch commitLatch = new CountDownLatch(1);
		willAnswer(i -> {
			commitLatch.countDown();
			return null;
		}).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(42)));
		given(consumer.assignment()).willReturn(records.keySet());
		TopicPartitionOffset[] topicPartitionOffset = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartitionOffset);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAckCount(Integer.MAX_VALUE);
		containerProps.setAckTime(10);
		containerProps.setClientId("clientId");
		containerProps.setMissingTopicsFatal(false);
		AtomicInteger recordCount = new AtomicInteger();
		containerProps.setMessageListener((MessageListener) r -> {
			recordCount.incrementAndGet();
		});
		Properties consumerProps = new Properties();
		consumerProps.setProperty(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "42000"); // wins
		containerProps.setKafkaConsumerProperties(consumerProps);
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		try {
			container.start();
			assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(recordCount.get()).isGreaterThan(0);
			verify(consumer).commitSync(
					Collections.singletonMap(topicPartition, new OffsetAndMetadata(1L, Optional.of(7), "")),
					Duration.ofSeconds(42));
		}
		finally {
			container.stop();
		}
	}

	@SuppressWarnings({ "unchecked", "rawtypes"})
	@Test
	public void testCommitErrorHandlerCalled() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000); // wins
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		willAnswer(i -> {
			throw new RuntimeException("Commit failed");
		}).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(45)));
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener) r -> {
		});
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		final CountDownLatch ehl = new CountDownLatch(1);
		container.setCommonErrorHandler(new CommonErrorHandler() {

			@Override
			public void handleOtherException(Exception thrownException, Consumer<?, ?> consumer,
					MessageListenerContainer container, boolean batchListener) {

				ehl.countDown();
			}
		});
		container.start();
		assertThat(ehl.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		containerProps.setMessageListener((BatchMessageListener) r -> {
		});
		container = new KafkaMessageListenerContainer<>(cf, containerProps);
		final CountDownLatch behl = new CountDownLatch(1);
		container.setCommonErrorHandler(new CommonErrorHandler() {

			@Override
			public void handleOtherException(Exception thrownException, Consumer<?, ?> consumer,
					MessageListenerContainer container, boolean batchListener) {

				behl.countDown();
			}

		});
		first.set(true);
		container.start();
		assertThat(behl.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void consumerThreadExceptionHandlerCalledForConsumerException() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(new ConsumerRecord<>("foo", 0, 0L, 1, "foo")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> first.getAndSet(false) ? consumerRecords : emptyRecords);
		RuntimeException commitException = new RuntimeException("Commit failed");
		willThrow(commitException).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(45)));
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0));
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> {
		});
		containerProps.setMissingTopicsFatal(false);
		CountDownLatch latch = new CountDownLatch(1);
		ConsumerThreadExceptionHandler handler = mock(ConsumerThreadExceptionHandler.class);
		willAnswer(i -> {
			latch.countDown();
			return null;
		}).given(handler).handle(any(), any(), any());
		containerProps.setConsumerThreadExceptionHandler(handler);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		try {
			container.start();
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			verify(handler).handle(commitException, consumer, container);
		}
		finally {
			container.stop();
		}
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void commonErrorHandlerCalledForConsumerExceptionWhenConsumerThreadExceptionHandlerNotConfigured()
			throws InterruptedException {

		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(new ConsumerRecord<>("foo", 0, 0L, 1, "foo")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> first.getAndSet(false) ? consumerRecords : emptyRecords);
		RuntimeException commitException = new RuntimeException("Commit failed");
		willThrow(commitException).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(45)));
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0));
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> {
		});
		containerProps.setMissingTopicsFatal(false);
		CountDownLatch latch = new CountDownLatch(1);
		CommonErrorHandler errorHandler = mock(CommonErrorHandler.class);
		willAnswer(i -> {
			latch.countDown();
			return null;
		}).given(errorHandler).handleOtherException(any(), any(), any(), eq(false));
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setCommonErrorHandler(errorHandler);
		try {
			container.start();
			assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
			verify(errorHandler).handleOtherException(commitException, consumer, container, false);
		}
		finally {
			container.stop();
		}
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void retriableCommitFailedExceptionDoesNotInvokeConsumerExceptionHandlers() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(new ConsumerRecord<>("foo", 0, 0L, 1, "foo")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> first.getAndSet(false) ? consumerRecords : emptyRecords);
		CountDownLatch commitLatch = new CountDownLatch(4);
		willAnswer(i -> {
			commitLatch.countDown();
			throw new RetriableCommitFailedException("");
		}).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(45)));
		ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0));
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> {
		});
		containerProps.setMissingTopicsFatal(false);
		ConsumerThreadExceptionHandler handler = mock(ConsumerThreadExceptionHandler.class);
		containerProps.setConsumerThreadExceptionHandler(handler);
		CommonErrorHandler errorHandler = mock(CommonErrorHandler.class);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setCommonErrorHandler(errorHandler);
		try {
			container.start();
			assertThat(commitLatch.await(10, TimeUnit.SECONDS)).isTrue();
			verify(handler, never()).handle(any(), any(), any());
			verify(errorHandler, never()).handleOtherException(any(), any(), any(), eq(false));
		}
		finally {
			container.stop();
		}
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void testFatalErrorOnAuthenticationException() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		testFatalErrorOnAuthenticationException(container, cf, false);
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void testFatalErrorOnAuthenticationExceptionConcurrent() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		ConcurrentMessageListenerContainer<Integer, String> container =
				new ConcurrentMessageListenerContainer<>(cf, containerProps);
		testFatalErrorOnAuthenticationException(container, cf, false);
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void testFatalErrorOnAuthenticationExceptionRestart() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		containerProps.setRestartAfterAuthExceptions(true);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		testFatalErrorOnAuthenticationException(container, cf, true);
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void testFatalErrorOnAuthenticationExceptionConcurrentRestart() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		containerProps.setRestartAfterAuthExceptions(true);
		ConcurrentMessageListenerContainer<Integer, String> container =
				new ConcurrentMessageListenerContainer<>(cf, containerProps);
		testFatalErrorOnAuthenticationException(container, cf, true);
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	private void testFatalErrorOnAuthenticationException(AbstractMessageListenerContainer container,
			ConsumerFactory<Integer, String> cf, boolean restart) throws InterruptedException {

		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"),
				container instanceof ConcurrentMessageListenerContainer ? eq("-0") : isNull(), any()))
						.willReturn(consumer);
		given(cf.getConfigurationProperties()).willReturn(new HashMap<>());

		AtomicBoolean first = new AtomicBoolean(true);
		willAnswer(inv -> {
			if (first.getAndSet(false)) {
				throw new AuthorizationException("test");
			}
			return ConsumerRecords.empty();
		}).given(consumer).poll(any());

		AtomicReference<ConsumerStoppedEvent.Reason> reason = new AtomicReference<>();
		CountDownLatch consumerStopped = new CountDownLatch(1);
		CountDownLatch containerStopped = new CountDownLatch(1);
		CountDownLatch containerStarted = new CountDownLatch(2);

		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppedEvent) {
				reason.set(((ConsumerStoppedEvent) e).getReason());
				consumerStopped.countDown();
			}
			else if (e instanceof ContainerStoppedEvent) {
				containerStopped.countDown();
			}
			else if (e instanceof ConsumerStartedEvent) {
				containerStarted.countDown();
			}
		});

		container.start();
		try {
			assertThat(consumerStopped.await(10, TimeUnit.SECONDS)).isTrue();
			assertThat(reason.get()).isEqualTo(Reason.AUTH);
			assertThat(containerStopped.await(10, TimeUnit.SECONDS)).isTrue();
			if (!restart) {
				assertThat(container.isInExpectedState()).isFalse();
			}
			else {
				assertThat(containerStarted.await(10, TimeUnit.SECONDS)).isTrue();
				assertThat(container.isInExpectedState()).isTrue();
			}
		}
		finally {
			container.stop();
		}
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void testFatalErrorOnAuthorizationException() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		given(cf.getConfigurationProperties()).willReturn(new HashMap<>());

		willThrow(AuthorizationException.class)
				.given(consumer).poll(any());

		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);

		AtomicReference<ConsumerStoppedEvent.Reason> reason = new AtomicReference<>();
		CountDownLatch consumerStopped = new CountDownLatch(1);
		CountDownLatch containerStopped = new CountDownLatch(1);

		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppedEvent) {
				reason.set(((ConsumerStoppedEvent) e).getReason());
				consumerStopped.countDown();
			}
			else if (e instanceof ContainerStoppedEvent) {
				containerStopped.countDown();
			}
		});

		container.start();
		assertThat(consumerStopped.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(reason.get()).isEqualTo(Reason.AUTH);
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void testNotFatalErrorOnAuthorizationException() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		given(cf.getConfigurationProperties()).willReturn(new HashMap<>());
		CountDownLatch latch = new CountDownLatch(2);
		CountDownLatch retryEvent = new CountDownLatch(2);
		CountDownLatch retrySuccessfulEventFired = new CountDownLatch(1);
		AtomicReference<ConsumerRetryAuthEvent.Reason> reason = new AtomicReference<>();
		willAnswer(invoc -> {
			if (latch.getCount() > 0) {
				latch.countDown();
				throw new TopicAuthorizationException("test");
			}
			else {
				return new ConsumerRecords<>(Collections.emptyMap(), Map.of());
			}
		}).given(consumer).poll(any());

		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		containerProps.setAuthExceptionRetryInterval(Duration.ofMillis(100));
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerRetryAuthEvent) {
				reason.set(((ConsumerRetryAuthEvent) e).getReason());
				retryEvent.countDown();
			}
			else if (e instanceof ConsumerRetryAuthSuccessfulEvent) {
				retrySuccessfulEventFired.countDown();
			}
		});
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(retryEvent.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(reason.get()).isEqualTo(ConsumerRetryAuthEvent.Reason.AUTHORIZATION);
		assertThat(retrySuccessfulEventFired.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(container.isInExpectedState()).isTrue();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void testFatalErrorOnFencedInstanceException() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		given(cf.getConfigurationProperties()).willReturn(new HashMap<>());

		willThrow(FencedInstanceIdException.class)
				.given(consumer).poll(any());

		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);

		CountDownLatch stopped = new CountDownLatch(1);

		container.setApplicationEventPublisher(e -> {
			if (e instanceof ContainerStoppedEvent) {
				stopped.countDown();
			}
		});

		container.start();
		assertThat(stopped.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
	}

	@SuppressWarnings({ "unchecked", "rawtypes" })
	@Test
	void testFatalErrorOnUnreleasedInstanceException() throws Exception {
		ConsumerFactory<Integer, String> cf = mock();
		Consumer<Integer, String> consumer = mock();
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		given(cf.getConfigurationProperties()).willReturn(new HashMap<>());

		willThrow(UnreleasedInstanceIdException.class)
				.given(consumer).poll(any());

		ContainerProperties containerProps = new ContainerProperties(topic1);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener) r -> { });
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);

		AtomicReference<ConsumerStoppedEvent.Reason> reason = new AtomicReference<>();
		CountDownLatch consumerStopped = new CountDownLatch(1);
		CountDownLatch containerStopped = new CountDownLatch(1);

		container.setApplicationEventPublisher(e -> {
			if (e instanceof ConsumerStoppedEvent) {
				reason.set(((ConsumerStoppedEvent) e).getReason());
				consumerStopped.countDown();
			}
			else if (e instanceof ContainerStoppedEvent) {
				containerStopped.countDown();
			}
		});

		container.start();
		assertThat(consumerStopped.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(reason.get()).isEqualTo(Reason.FENCED);
		assertThat(containerStopped.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.isInExpectedState()).isFalse();
		container.stop();
	}

	@SuppressWarnings({ "unchecked" })
	@Test
	public void testCooperativeRebalance() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new LinkedHashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000);
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		Collection<TopicPartition> topics = new ArrayList<>();
		TopicPartition topicPartition0 = new TopicPartition("foo", 0);
		topics.add(topicPartition0);
		topics.add(new TopicPartition("foo", 1));
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean rebalance = new AtomicBoolean(true);
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(1);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			if (rebalance.getAndSet(false)) {
				rebal.get().onPartitionsRevoked(Collections.emptyList());
				rebal.get().onPartitionsAssigned(topics);
				rebal.get().onPartitionsRevoked(Collections.singletonList(topicPartition0));
				rebal.get().onPartitionsAssigned(Collections.emptyList());
				latch.countDown();
			}
			return emptyRecords;
		});
		willAnswer(invoc -> {
			rebal.set(invoc.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));

		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setMessageListener((MessageListener<?, ?>) msg -> { });
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.getAssignedPartitions()).hasSize(1);
		container.stop();
	}

	@Test
	void testCommitRebalanceInProgressBatch() throws Exception {
		testCommitRebalanceInProgressGuts(AckMode.BATCH, 3, commits -> {
			TopicPartition tp0 = new TopicPartition("foo", 0);
			TopicPartition tp1 = new TopicPartition("foo", 1);
			assertThat(commits).containsExactly(
					Map.of(tp0, new OffsetAndMetadata(0), tp1, new OffsetAndMetadata(0)),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), ""),
							tp1, new OffsetAndMetadata(2, Optional.of(10), "")),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), ""),
							tp1, new OffsetAndMetadata(2, Optional.of(10), "")),
					Map.of(tp1, new OffsetAndMetadata(3, Optional.of(11), "")),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), "")));
		});
	}

	@Test
	void testCommitRebalanceInProgressRecord() throws Exception {
		testCommitRebalanceInProgressGuts(AckMode.RECORD, 6, commits -> {
			TopicPartition tp0 = new TopicPartition("foo", 0);
			TopicPartition tp1 = new TopicPartition("foo", 1);
			assertThat(commits).containsExactly(
					Map.of(tp0, new OffsetAndMetadata(0), tp1, new OffsetAndMetadata(0)),
					Map.of(tp0, new OffsetAndMetadata(1, Optional.of(7), "")),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), "")),
					Map.of(tp1, new OffsetAndMetadata(1, Optional.of(9), "")),
					Map.of(tp1, new OffsetAndMetadata(2, Optional.of(10), "")),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), ""),
							tp1, new OffsetAndMetadata(2, Optional.of(10), "")),
					Map.of(tp1, new OffsetAndMetadata(3, Optional.of(11), "")),
					Map.of(tp0, new OffsetAndMetadata(2, Optional.of(8), "")));
		});
	}

	@SuppressWarnings({ "unchecked" })
	private void testCommitRebalanceInProgressGuts(AckMode ackMode, int exceptions,
			java.util.function.Consumer<List<Map<TopicPartition, OffsetAndMetadata>>> verifier) throws Exception {

		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new LinkedHashMap<>();
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new LinkedHashMap<>();
		TopicPartition topicPartition0 = new TopicPartition("foo", 0);
		records.put(topicPartition0, Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(7)),
				new ConsumerRecord<>("foo", 0, 1L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bar", new RecordHeaders(), Optional.of(8))));
		records.put(new TopicPartition("foo", 1), Arrays.asList(
				new ConsumerRecord<>("foo", 1, 0L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(9)),
				new ConsumerRecord<>("foo", 1, 1L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "bar", new RecordHeaders(), Optional.of(10))));
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> additionalRecords = Collections.singletonMap(
			new TopicPartition("foo", 1),
				Collections.singletonList(new ConsumerRecord<>("foo", 1, 2L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
						0, 0, 1, "foo", new RecordHeaders(), Optional.of(11))));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> additionalConsumerRecords = new ConsumerRecords<>(additionalRecords, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicInteger providerCalls = new AtomicInteger();
		AtomicInteger pollIteration = new AtomicInteger();
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(3);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			int call = pollIteration.getAndIncrement();
			final ConsumerRecords<Integer, String> result;
			if (call == 0) {
				rebal.get().onPartitionsRevoked(Collections.emptyList());
				rebal.get().onPartitionsAssigned(records.keySet());
				assertThat(providerCalls.get()).isEqualTo(2); // initial assignment only
				result = consumerRecords;
			}
			else if (call == 1) {
				assertThat(providerCalls.get()).isEqualTo(ackMode == AckMode.BATCH ? 4 : 6);
				result = additionalConsumerRecords;
			}
			else if (call == 2) {
				assertThat(providerCalls.get()).isEqualTo(ackMode == AckMode.BATCH ? 5 : 7);
				rebal.get().onPartitionsRevoked(Collections.singletonList(topicPartition0));
				assertThat(providerCalls.get()).isEqualTo(ackMode == AckMode.BATCH ? 5 : 7);
				rebal.get().onPartitionsAssigned(Collections.emptyList());
				result = emptyRecords;
			}
			else {
				result = emptyRecords;
			}
			latch.countDown();
			return result;
		});
		willAnswer(invoc -> {
			rebal.set(invoc.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
		AtomicInteger commitCount = new AtomicInteger();
		willAnswer(invoc -> {
			commits.add(invoc.getArgument(0, Map.class));
			if (commitCount.getAndIncrement() < exceptions) {
				throw new RebalanceInProgressException();
			}
			return null;
		}).given(consumer).commitSync(any(), any());
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setOffsetAndMetadataProvider((metadata, offset) -> {
			providerCalls.incrementAndGet();
			return new OffsetAndMetadata(offset);
		});
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener<?, ?>) msg -> { });
		Properties consumerProps = new Properties();
		containerProps.setKafkaConsumerProperties(consumerProps);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		verifier.accept(commits);
		assertThat(providerCalls.get()).isEqualTo(ackMode == AckMode.BATCH ? 5 : 7);
	}

	@SuppressWarnings({ "unchecked"})
	@Test
	void testCommitFailsOnRevoke() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new LinkedHashMap<>();
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		TopicPartition topicPartition0 = new TopicPartition("foo", 0);
		records.put(topicPartition0, Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		records.put(new TopicPartition("foo", 1), Arrays.asList(
				new ConsumerRecord<>("foo", 1, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 1, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		AtomicInteger rebalance = new AtomicInteger();
		AtomicReference<ConsumerRebalanceListener> rebal = new AtomicReference<>();
		CountDownLatch latch = new CountDownLatch(2);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			int call = rebalance.getAndIncrement();
			if (call == 0) {
				rebal.get().onPartitionsRevoked(Collections.emptyList());
				rebal.get().onPartitionsAssigned(records.keySet());
			}
			else if (call == 1) {
				rebal.get().onPartitionsRevoked(Collections.singletonList(topicPartition0));
				rebal.get().onPartitionsAssigned(Collections.emptyList());
			}
			latch.countDown();
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		willAnswer(invoc -> {
			rebal.set(invoc.getArgument(1));
			return null;
		}).given(consumer).subscribe(any(Collection.class), any(ConsumerRebalanceListener.class));
		List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
		AtomicBoolean firstCommit = new AtomicBoolean(true);
		willAnswer(invoc -> {
			commits.add(invoc.getArgument(0, Map.class));
			if (!firstCommit.getAndSet(false)) {
				throw new CommitFailedException();
			}
			return null;
		}).given(consumer).commitSync(any(), any());
		ContainerProperties containerProps = new ContainerProperties("foo");
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.MANUAL);
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		AtomicReference<Acknowledgment> acknowledgment = new AtomicReference<>();
		containerProps.setMessageListener(
				(AcknowledgingMessageListener<Object, Object>) (rec, ack) -> acknowledgment.set(ack));
		containerProps.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {

			@Override
			public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer,
					Collection<TopicPartition> partitions) {

				if (acknowledgment.get() != null) {
					acknowledgment.get().acknowledge();
				}
			}

		});
		Properties consumerProps = new Properties();
		containerProps.setKafkaConsumerProperties(consumerProps);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(container.getAssignedPartitions()).hasSize(1);
		container.stop();
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void testCommitSyncRetries() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000); // wins
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), Arrays.asList(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
				new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		CountDownLatch latch = new CountDownLatch(4);
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		willAnswer(i -> {
			latch.countDown();
			throw new RetriableCommitFailedException("");
		}).given(consumer).commitSync(anyMap(), eq(Duration.ofSeconds(45)));
		containerProps.setSyncCommits(true);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener) r -> {
		});
		containerProps.setMissingTopicsFatal(false);
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		verify(consumer, times(4)).commitSync(any(), any());
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void commitAfterHandleManual() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000); // wins
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(
				new ConsumerRecord<>("foo", 0, 0L, 1, "foo")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setAckMode(AckMode.MANUAL);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setIdleEventInterval(100L);
		containerProps.setMessageListener((MessageListener) r -> {
			throw new RuntimeException("test");
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		AtomicBoolean recovered = new AtomicBoolean();
		CountDownLatch latch = new CountDownLatch(1);
		container.setCommonErrorHandler(new DefaultErrorHandler((rec, ex) -> {
					recovered.set(true);
					latch.countDown();
				},
				new FixedBackOff(0, 0)));
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(recovered.get()).isTrue();
		verify(consumer).commitSync(any(), any());
	}

	@Test
	@SuppressWarnings({ "unchecked", "rawtypes" })
	void stopImmediately() throws InterruptedException {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		Map<String, Object> cfProps = new HashMap<>();
		cfProps.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 45000); // wins
		given(cf.getConfigurationProperties()).willReturn(cfProps);
		final Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records =
				Map.of(new TopicPartition("foo", 0), Arrays.asList(new ConsumerRecord<>("foo", 0, 0L, 1, "foo"),
						new ConsumerRecord<>("foo", 0, 1L, 1, "bar")));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		ConsumerRecords<Integer, String> emptyRecords = new ConsumerRecords<>(Collections.emptyMap(), Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : emptyRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };
		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setStopImmediate(true);
		AtomicInteger delivered = new AtomicInteger();
		AtomicReference<KafkaMessageListenerContainer> containerRef = new AtomicReference<>();
		containerProps.setMessageListener((MessageListener) r -> {
			delivered.incrementAndGet();
			containerRef.get().stop(() -> { });
		});
		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		containerRef.set(container);
		CountDownLatch latch = new CountDownLatch(1);
		container.setApplicationEventPublisher(event -> {
			if (event instanceof ConsumerStoppedEvent) {
				latch.countDown();
			}
		});
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(delivered.get()).isEqualTo(1);
		verify(consumer).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(1L))), any());
	}

	@Test
	@SuppressWarnings({"unchecked"})
	public void testInvokeRecordInterceptorSuccess() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("foo", 0, 1L, 1, "bar");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setMissingTopicsFatal(false);

		CountDownLatch latch = new CountDownLatch(2);
		MessageListener<Integer, String> messageListener = spy(
				new MessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data) {
						latch.countDown();
						if (latch.getCount() == 0) {
							records.clear();
						}
					}

				});
		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");

		CountDownLatch afterLatch = new CountDownLatch(2);
		RecordInterceptor<Integer, String> recordInterceptor1 = spy(new RecordInterceptor<Integer, String>() {

			@Override
			public @NonNull ConsumerRecord<Integer, String> intercept(ConsumerRecord<Integer, String> record,
					Consumer<Integer, String> consumer) {

				return record;
			}

			@Override
			public void clearThreadState(Consumer<?, ?> consumer) {
				afterLatch.countDown();
			}

		});

		RecordInterceptor<Integer, String> recordInterceptor2 = spy(new RecordInterceptor<Integer, String>() {

			@Override
			public @NonNull ConsumerRecord<Integer, String> intercept(ConsumerRecord<Integer, String> record,
																	Consumer<Integer, String> consumer) {

				return record;
			}

			@Override
			public void clearThreadState(Consumer<?, ?> consumer) {
				afterLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setRecordInterceptor(new CompositeRecordInterceptor<>());
		if (container.getRecordInterceptor() instanceof CompositeRecordInterceptor<Integer, String> composite) {
			composite.addRecordInterceptor(recordInterceptor1);
			composite.addRecordInterceptor(recordInterceptor2);
		}

		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(afterLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(recordInterceptor1, recordInterceptor2, messageListener, consumer);
		inOrder.verify(recordInterceptor1).setupThreadState(eq(consumer));
		inOrder.verify(recordInterceptor2).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(recordInterceptor1).intercept(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).intercept(eq(firstRecord), eq(consumer));
		inOrder.verify(messageListener).onMessage(eq(firstRecord));
		inOrder.verify(recordInterceptor1).success(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).success(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor1).afterRecord(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).afterRecord(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor1).intercept(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).intercept(eq(secondRecord), eq(consumer));
		inOrder.verify(messageListener).onMessage(eq(secondRecord));
		inOrder.verify(recordInterceptor1).success(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).success(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor1).afterRecord(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor2).afterRecord(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor1).clearThreadState(eq(consumer));
		inOrder.verify(recordInterceptor2).clearThreadState(eq(consumer));
		container.stop();
	}

	private static Stream<Arguments> paramsForRecordAllSkipped() {
		return Stream.of(
				Arguments.of(AckMode.RECORD, false),
				Arguments.of(AckMode.RECORD, true),
				Arguments.of(AckMode.BATCH, false),
				Arguments.of(AckMode.BATCH, true),
				Arguments.of(AckMode.MANUAL, false),
				Arguments.of(AckMode.MANUAL, true));
		}

	@ParameterizedTest(name = "{index} testInvokeRecordInterceptorAllSkipped AckMode.{0} early intercept {1}")
	@MethodSource("paramsForRecordAllSkipped")
	@SuppressWarnings({"unchecked"})
	public void testInvokeRecordInterceptorAllSkipped(AckMode ackMode, boolean early) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("foo", 0, 1L, 1, "bar");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		CountDownLatch pollLatch = new CountDownLatch(4);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			pollLatch.countDown();
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : ConsumerRecords.empty();
		});
		CountDownLatch latch = new CountDownLatch(AckMode.RECORD.equals(ackMode) ? 2 : 1);
		willAnswer(inv -> {
			latch.countDown();
			return null;
		}).given(consumer).commitSync(any(), any());
		CountDownLatch closeLatch = new CountDownLatch(1);
		willAnswer(inv -> {
			closeLatch.countDown();
			return null;
		}).given(consumer).close();
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(AckMode.MANUAL.equals(ackMode));

		containerProps.setMessageListener((MessageListener<?, ?>) msg -> {
		});
		containerProps.setClientId("clientId");
		if (early) {
			containerProps.setKafkaAwareTransactionManager(mock(KafkaAwareTransactionManager.class));
		}

		CountDownLatch afterRecordLatch = new CountDownLatch(2);
		RecordInterceptor<Integer, String> recordInterceptor = spy(new RecordInterceptor<Integer, String>() {

			@Override
			public @Nullable ConsumerRecord<Integer, String> intercept(ConsumerRecord<Integer, String> record,
					Consumer<Integer, String> consumer) {

				return null;
			}

			public void afterRecord(ConsumerRecord<Integer, String> record, Consumer<Integer, String> consumer) {
				afterRecordLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setRecordInterceptor(recordInterceptor);
		container.setInterceptBeforeTx(early);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(afterRecordLatch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(pollLatch.await(10, TimeUnit.SECONDS)).isTrue();
		container.stop();
		assertThat(closeLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(recordInterceptor, consumer);
		inOrder.verify(recordInterceptor).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(recordInterceptor).intercept(eq(firstRecord), eq(consumer));
		if (AckMode.RECORD.equals(ackMode)) {
			inOrder.verify(consumer).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(1L))),
					any(Duration.class));
		}
		else {
			verify(consumer, never()).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(1L))),
					any(Duration.class));
		}
		inOrder.verify(recordInterceptor).success(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor).afterRecord(eq(firstRecord), eq(consumer));
		inOrder.verify(recordInterceptor).intercept(eq(secondRecord), eq(consumer));
		if (AckMode.RECORD.equals(ackMode)) {
			inOrder.verify(consumer).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(2L))),
					any(Duration.class));
		}
		inOrder.verify(recordInterceptor).success(eq(secondRecord), eq(consumer));
		inOrder.verify(recordInterceptor).afterRecord(eq(secondRecord), eq(consumer));
		if (AckMode.BATCH.equals(ackMode) || AckMode.MANUAL.equals(ackMode)) {
			inOrder.verify(consumer).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(2L))),
					any(Duration.class));
		}
		inOrder.verify(consumer).close();
		verify(consumer, never()).pause(any());
	}

	private static Stream<Arguments> paramsForBatchAllSkipped() {
		return Stream.of(
				Arguments.of(AckMode.BATCH, false),
				Arguments.of(AckMode.BATCH, true),
				Arguments.of(AckMode.MANUAL, false),
				Arguments.of(AckMode.MANUAL, true));
	}

	@ParameterizedTest(name = "{index} testInvokeBatchInterceptorAllSkipped AckMode.{0} early intercept {1}")
	@MethodSource("paramsForBatchAllSkipped")
	@SuppressWarnings("unchecked")
	public void testInvokeBatchInterceptorAllSkipped(AckMode ackMode, boolean early) throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("foo", 0, 1L, 1, "bar");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		AtomicBoolean first = new AtomicBoolean(true);
		CountDownLatch pollLatch = new CountDownLatch(4);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			pollLatch.countDown();
			Thread.sleep(50);
			return first.getAndSet(false) ? consumerRecords : ConsumerRecords.empty();
		});
		CountDownLatch latch = new CountDownLatch(1);
		willAnswer(inv -> {
			latch.countDown();
			return null;
		}).given(consumer).commitSync(any(), any());
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ackMode);
		containerProps.setAsyncAcks(AckMode.MANUAL.equals(ackMode));

		containerProps.setMessageListener((BatchMessageListener<?, ?>) msgs -> {
		});
		containerProps.setClientId("clientId");
		if (early) {
			containerProps.setKafkaAwareTransactionManager(mock(KafkaAwareTransactionManager.class));
		}

		BatchInterceptor<Integer, String> interceptor = spy(new BatchInterceptor<Integer, String>() {

			@Override
			public @Nullable ConsumerRecords<Integer, String> intercept(ConsumerRecords<Integer, String> records,
					Consumer<Integer, String> consumer) {

				return null;
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBatchInterceptor(interceptor);
		container.setInterceptBeforeTx(early);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(interceptor, consumer);
		inOrder.verify(interceptor).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(interceptor).intercept(any(), eq(consumer));
		inOrder.verify(consumer).commitSync(eq(Map.of(new TopicPartition("foo", 0), new OffsetAndMetadata(2L))),
				any(Duration.class));
		assertThat(pollLatch.await(10, TimeUnit.SECONDS)).isTrue();
		verify(consumer, never()).pause(any());
		container.stop();
	}

	@Test
	@SuppressWarnings({"unchecked"})
	public void testInvokeRecordInterceptorFailure() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> record = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(record));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		CountDownLatch latch = new CountDownLatch(1);
		MessageListener<Integer, String> messageListener = spy(
				new MessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(ConsumerRecord<Integer, String> data) {
						latch.countDown();
						records.clear();
						throw new IllegalArgumentException("Failed record");
					}

				});

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.RECORD);
		containerProps.setMissingTopicsFatal(false);
		containerProps.setMessageListener(messageListener);
		containerProps.setClientId("clientId");

		CountDownLatch afterLatch = new CountDownLatch(1);
		RecordInterceptor<Integer, String> recordInterceptor = spy(new RecordInterceptor<Integer, String>() {

			@Override
			public @NonNull ConsumerRecord<Integer, String> intercept(ConsumerRecord<Integer, String> record,
					Consumer<Integer, String> consumer) {

				return record;
			}

			@Override
			public void clearThreadState(Consumer<?, ?> consumer) {
				afterLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setRecordInterceptor(recordInterceptor);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(afterLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(recordInterceptor, messageListener, consumer);
		inOrder.verify(recordInterceptor).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(recordInterceptor).intercept(eq(record), eq(consumer));
		inOrder.verify(messageListener).onMessage(eq(record));
		inOrder.verify(recordInterceptor).failure(eq(record), any(), eq(consumer));
		inOrder.verify(recordInterceptor).afterRecord(eq(record), eq(consumer));
		inOrder.verify(recordInterceptor).clearThreadState(eq(consumer));
		container.stop();
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testInvokeBatchInterceptorSuccess() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("foo", 0, 1L, 1, "bar");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		CountDownLatch latch = new CountDownLatch(1);
		BatchMessageListener<Integer, String> batchMessageListener = spy(
				new BatchMessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(List<ConsumerRecord<Integer, String>> data) {
						latch.countDown();
						records.clear();
					}

				});

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setMissingTopicsFatal(false);
		containerProps.setMessageListener(batchMessageListener);
		containerProps.setClientId("clientId");

		CountDownLatch afterLatch = new CountDownLatch(1);
		BatchInterceptor<Integer, String> batchInterceptor = spy(new BatchInterceptor<Integer, String>() {

			@Override
			public ConsumerRecords<Integer, String> intercept(ConsumerRecords<Integer, String> records,
					Consumer<Integer, String> consumer) {

				return records;
			}

			@Override
			public void clearThreadState(Consumer<?, ?> consumer) {
				afterLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBatchInterceptor(batchInterceptor);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(afterLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(batchInterceptor, batchMessageListener, consumer);
		inOrder.verify(batchInterceptor).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(batchInterceptor).intercept(eq(consumerRecords), eq(consumer));
		inOrder.verify(batchMessageListener).onMessage(eq(List.of(firstRecord, secondRecord)));
		inOrder.verify(batchInterceptor).success(eq(consumerRecords), eq(consumer));
		inOrder.verify(batchInterceptor).clearThreadState(eq(consumer));
		container.stop();
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testInvokeBatchInterceptorFailure() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("foo", 0, 0L, 1, "foo");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("foo", 0, 1L, 1, "bar");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("foo", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			Thread.sleep(50);
			return consumerRecords;
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("foo", 0) };

		CountDownLatch latch = new CountDownLatch(1);
		BatchMessageListener<Integer, String> batchMessageListener = spy(
				new BatchMessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(List<ConsumerRecord<Integer, String>> data) {
						latch.countDown();
						records.clear();
						throw new IllegalArgumentException("Failed record");
					}

				});

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(AckMode.BATCH);
		containerProps.setMissingTopicsFatal(false);
		containerProps.setMessageListener(batchMessageListener);
		containerProps.setClientId("clientId");

		CountDownLatch afterLatch = new CountDownLatch(1);
		BatchInterceptor<Integer, String> batchInterceptor = spy(new BatchInterceptor<Integer, String>() {

			@Override
			public ConsumerRecords<Integer, String> intercept(ConsumerRecords<Integer, String> records,
															Consumer<Integer, String> consumer) {
				return records;
			}

			@Override
			public void clearThreadState(Consumer<?, ?> consumer) {
				afterLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setBatchInterceptor(batchInterceptor);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(afterLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(batchInterceptor, batchMessageListener, consumer);
		inOrder.verify(batchInterceptor).setupThreadState(eq(consumer));
		inOrder.verify(consumer).poll(Duration.ofMillis(ContainerProperties.DEFAULT_POLL_TIMEOUT));
		inOrder.verify(batchInterceptor).intercept(eq(consumerRecords), eq(consumer));
		inOrder.verify(batchMessageListener).onMessage(eq(List.of(firstRecord, secondRecord)));
		inOrder.verify(batchInterceptor).failure(eq(consumerRecords), any(), eq(consumer));
		inOrder.verify(batchInterceptor).clearThreadState(eq(consumer));
		container.stop();
	}

	@Test
	@SuppressWarnings("unchecked")
	public void invokeBatchInterceptorSuccessFailureOnRetry() throws Exception {
		ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		ConsumerRecord<Integer, String> firstRecord = new ConsumerRecord<>("test-topic", 0, 0L, 1, "data-1");
		ConsumerRecord<Integer, String> secondRecord = new ConsumerRecord<>("test-topic", 0, 1L, 1, "data-2");
		Map<TopicPartition, List<ConsumerRecord<Integer, String>>> records = new HashMap<>();
		records.put(new TopicPartition("test-topic", 0), List.of(firstRecord, secondRecord));
		ConsumerRecords<Integer, String> consumerRecords = new ConsumerRecords<>(records, Map.of());
		AtomicInteger invocation = new AtomicInteger(0);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> {
			if (invocation.getAndIncrement() == 0) {
				return consumerRecords;
			}
			else {
				// Subsequent polls after the first one returns empty records.
				return new ConsumerRecords<Integer, String>(Map.of(), Map.of());
			}
		});
		TopicPartitionOffset[] topicPartition = new TopicPartitionOffset[] {
				new TopicPartitionOffset("test-topic", 0) };

		AtomicInteger attempts = new AtomicInteger(3); // 3 failures, 1 success
		// Cannot be lambda: Mockito doesn't mock final classes
		BatchMessageListener<Integer, String> batchMessageListener = spy(
				new BatchMessageListener<Integer, String>() { // Cannot be lambda: Mockito doesn't mock final classes

					@Override
					public void onMessage(List<ConsumerRecord<Integer, String>> data) {
						if (attempts.getAndDecrement() > 0) {
							throw new IllegalArgumentException("Failed record");
						}
					}

				});

		ContainerProperties containerProps = new ContainerProperties(topicPartition);
		containerProps.setGroupId("grp");
		containerProps.setAckMode(ContainerProperties.AckMode.BATCH);
		containerProps.setMissingTopicsFatal(false);
		containerProps.setMessageListener(batchMessageListener);
		containerProps.setClientId("clientId");

		CountDownLatch successLatch = new CountDownLatch(1);

		BatchInterceptor<Integer, String> batchInterceptor = spy(new BatchInterceptor<Integer, String>() {

			@Override
			public ConsumerRecords<Integer, String> intercept(ConsumerRecords<Integer, String> records,
															Consumer<Integer, String> consumer) {
				return records;
			}

			@Override
			public void success(ConsumerRecords<Integer, String> records, Consumer<Integer, String> consumer) {
				successLatch.countDown();
			}

		});

		KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0, 3)));
		container.setBatchInterceptor(batchInterceptor);
		container.start();

		assertThat(successLatch.await(10, TimeUnit.SECONDS)).isTrue();

		InOrder inOrder = inOrder(batchInterceptor, batchMessageListener, consumer);
		for (int i = 0; i < 3; i++) {
			inOrder.verify(batchInterceptor).intercept(eq(consumerRecords), eq(consumer));
			inOrder.verify(batchMessageListener).onMessage(eq(List.of(firstRecord, secondRecord)));
			inOrder.verify(batchInterceptor).failure(eq(consumerRecords), any(), eq(consumer));
		}
		inOrder.verify(batchInterceptor).intercept(eq(consumerRecords), eq(consumer));
		inOrder.verify(batchMessageListener).onMessage(eq(List.of(firstRecord, secondRecord)));
		inOrder.verify(batchInterceptor).success(eq(consumerRecords), eq(consumer));
		container.stop();
	}

	@Test
	public void testOffsetAndMetadataWithoutProvider() throws InterruptedException {
		testOffsetAndMetadata(null, new OffsetAndMetadata(1));
	}

	@Test
	public void testOffsetAndMetadataWithProvider() throws InterruptedException {
		testOffsetAndMetadata((listenerMetadata, offset) ->
				new OffsetAndMetadata(offset, listenerMetadata.getGroupId()),
				new OffsetAndMetadata(1, "grp"));
	}

	@SuppressWarnings("unchecked")
	private void testOffsetAndMetadata(OffsetAndMetadataProvider provider, OffsetAndMetadata expectedOffsetAndMetadata) throws InterruptedException {
		final ConsumerFactory<Integer, String> cf = mock(ConsumerFactory.class);
		final Consumer<Integer, String> consumer = mock(Consumer.class);
		given(cf.createConsumer(eq("grp"), eq("clientId"), isNull(), any())).willReturn(consumer);
		given(consumer.poll(any(Duration.class))).willAnswer(i -> new ConsumerRecords<>(
				Map.of(
						new TopicPartition("foo", 0),
						Collections.singletonList(new ConsumerRecord<>("foo", 0, 0L, 1, "foo"))
				), Map.of()
		));
		final ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> offsetsCaptor = ArgumentCaptor.forClass(Map.class);
		final CountDownLatch latch = new CountDownLatch(1);
		willAnswer(invocation -> {
			latch.countDown();
			return null;
		}).given(consumer).commitAsync(offsetsCaptor.capture(), any());
		final ContainerProperties containerProps = new ContainerProperties(new TopicPartitionOffset("foo", 0));
		containerProps.setGroupId("grp");
		containerProps.setClientId("clientId");
		containerProps.setSyncCommits(false);
		containerProps.setMessageListener((MessageListener<Integer, String>) data -> {
		});
		containerProps.setCommitCallback((offsets, exception) -> {
		});
		containerProps.setOffsetAndMetadataProvider(provider);
		final KafkaMessageListenerContainer<Integer, String> container =
				new KafkaMessageListenerContainer<>(cf, containerProps);
		container.start();
		assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
		assertThat(offsetsCaptor.getValue())
				.hasSize(1)
				.containsValue(expectedOffsetAndMetadata);
		container.stop();
	}

	private Consumer<?, ?> spyOnConsumer(KafkaMessageListenerContainer<Integer, String> container) {
		Consumer<?, ?> consumer =
				KafkaTestUtils.getPropertyValue(container, "listenerConsumer.consumer", Consumer.class);
		consumer = spy(consumer);
//		consumer = mock(KafkaConsumer.class, withSettings()
//				.verboseLogging()
//				.spiedInstance(consumer)
//				.defaultAnswer(CALLS_REAL_METHODS));
		new DirectFieldAccessor(KafkaTestUtils.getPropertyValue(container, "listenerConsumer"))
				.setPropertyValue("consumer", consumer);
		return consumer;
	}

	private KafkaMessageListenerContainer<Integer, String> spyOnContainer(KafkaMessageListenerContainer<Integer,
			String> container, final CountDownLatch stubbingComplete) {

		KafkaMessageListenerContainer<Integer, String> spy = spy(container);
		willAnswer(i -> {
			if (stubbingComplete.getCount() > 0 && Thread.currentThread().getName().endsWith("-C-1")) {
				try {
					stubbingComplete.await(10, TimeUnit.SECONDS);
				}
				catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
			return i.callRealMethod();
		}).given(spy).isRunning();
		return spy;
	}

	@SuppressWarnings("serial")
	public static class FooEx extends RuntimeException {

	}

	public static class Foo {

		private String bar;

		public Foo() {
		}

		public Foo(String bar) {
			this.bar = bar;
		}

		public String getBar() {
			return this.bar;
		}

		public void setBar(String bar) {
			this.bar = bar;
		}

		@Override
		public String toString() {
			return "Foo [bar=" + this.bar + "]";
		}

	}

	public static class Foo1 {

		private String bar;

		public Foo1() {
		}

		public Foo1(String bar) {
			this.bar = bar;
		}

		public String getBar() {
			return this.bar;
		}

		public void setBar(String bar) {
			this.bar = bar;
		}

		@Override
		public String toString() {
			return "Foo1 [bar=" + this.bar + "]";
		}

	}

	public static class Bar extends Foo {

		private String baz;

		public Bar() {
		}

		public Bar(String baz) {
			this.baz = baz;
		}

		@SuppressWarnings("unused")
		private String getBaz() {
			return this.baz;
		}

		@SuppressWarnings("unused")
		private void setBaz(String baz) {
			this.baz = baz;
		}

		@Override
		public String toString() {
			return "Bar [baz=" + this.baz + "]";
		}

	}

	public static class Bar1 extends Foo1 {

		private String baz;

		public Bar1() {
		}

		public Bar1(String baz) {
			this.baz = baz;
		}

		@SuppressWarnings("unused")
		private String getBaz() {
			return this.baz;
		}

		@SuppressWarnings("unused")
		private void setBaz(String baz) {
			this.baz = baz;
		}

		@Override
		public String toString() {
			return "Bar1 [baz=" + this.baz + "]";
		}

	}

}
