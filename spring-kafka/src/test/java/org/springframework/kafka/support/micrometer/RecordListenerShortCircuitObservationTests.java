/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.micrometer;

import java.lang.reflect.Method;
import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.listener.adapter.FilteringMessageListenerAdapter;
import org.springframework.kafka.listener.adapter.HandlerAdapter;
import org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter;
import org.springframework.kafka.retrytopic.RetryTopicHeaders;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.backoff.FixedBackOff;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Verify that a record listener observation is stopped, and only once, also when the
 * record does not reach the listener method.
 *
 * @author WooSeung Kim
 */
@SpringJUnitConfig
@EmbeddedKafka(topics = {"short.circuit", "short.async", "short.retry", "short.plain", "short.tx"}, partitions = 1)
@DirtiesContext
class RecordListenerShortCircuitObservationTests {

	@Test
	void stopsOncePerRecord(@Autowired KafkaTemplate<String, String> template,
			@Autowired ObservationEvents events, @Autowired Listeners listeners) throws Exception {

		for (String value : List.of("skip", "reject", "badHandler", "filter", "poison", "badReply", "badSend", "ok",
				"fatal")) {

			template.send("short.circuit", value, value).get(10, TimeUnit.SECONDS);
		}
		assertThat(listeners.recordsStopped.get(30, TimeUnit.SECONDS)).isEqualTo(ConsumerStoppedEvent.Reason.ERROR);
		assertThat(listeners.received).containsExactly("badReply", "badSend", "ok", "fatal");
		assertThat(listeners.recovered).contains("badHandler", "badSend");
		assertThat(events.of("skip")).containsExactly("stop");
		assertThat(events.of("reject")).containsExactly("IllegalArgumentException", "stop");
		assertThat(events.of("badHandler")).containsExactly("IllegalArgumentException", "stop");
		assertThat(events.of("filter")).containsExactly("stop");
		assertThat(events.of("poison")).containsExactly("DeserializationException", "stop");
		assertThat(events.of("badReply")).containsExactly("IllegalStateException", "stop");
		assertThat(events.of("badSend")).containsExactly("KafkaException", "stop");
		assertThat(events.of("ok")).containsExactly("stop");
		assertThat(events.of("fatal")).containsExactly("AssertionError", "stop");
	}

	@Test
	void asyncResultStopsOnCompletion(@Autowired KafkaTemplate<String, String> template,
			@Autowired ObservationEvents events, @Autowired Listeners listeners,
			@Autowired KafkaListenerEndpointRegistry registry) throws Exception {

		template.send("short.async", "asyncSkip", "skip").get(10, TimeUnit.SECONDS);
		template.send("short.async", "pending", "pending").get(10, TimeUnit.SECONDS);
		assertThat(listeners.asyncReturned.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(events.of("asyncSkip")).containsExactly("stop");
		assertThat(events.of("pending")).isEmpty();
		listeners.result.complete(null);
		assertThat(events.of("pending")).containsExactly("stop");
		template.send("short.async", "asyncBroken", "asyncBroken").get(10, TimeUnit.SECONDS);
		await().atMost(Duration.ofSeconds(30)).until(() -> events.of("asyncBroken").contains("stop"));
		template.send("short.async", "asyncFatal", "asyncFatal").get(10, TimeUnit.SECONDS);
		MessageListenerContainer container = Objects.requireNonNull(registry.getListenerContainer("async"));
		await().atMost(Duration.ofSeconds(30)).until(() -> !container.isRunning());
		assertThat(events.of("asyncBroken")).containsExactly("UnsupportedOperationException", "stop");
		assertThat(events.of("asyncFatal")).containsExactly("AssertionError", "stop");
	}

	@Test
	void earlyRetryPollIsNotSuccess(@Autowired KafkaTemplate<String, String> template,
			@Autowired ObservationEvents events) throws Exception {

		ProducerRecord<String, String> record = new ProducerRecord<>("short.retry", "early", "early");
		long dueTimestamp = System.currentTimeMillis() + Duration.ofHours(1).toMillis();
		record.headers().add(RetryTopicHeaders.DEFAULT_HEADER_BACKOFF_TIMESTAMP,
				BigInteger.valueOf(dueTimestamp).toByteArray());
		template.send(record).get(10, TimeUnit.SECONDS);
		await().atMost(Duration.ofSeconds(30)).until(() -> events.of("early").contains("stop"));
		assertThat(events.of("early")).containsExactly("KafkaBackoffException", "stop");
	}

	@Test
	void stopsOnceWithPlainListener(@Autowired KafkaTemplate<String, String> template,
			@Autowired ConcurrentKafkaListenerContainerFactory<String, String> factory,
			@Autowired ObservationEvents events) throws Exception {

		Method method = getClass().getDeclaredMethod("fail");
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				new RecordMessagingMessageListenerAdapter<>(this, method);
		adapter.setHandlerMethod(new HandlerAdapter(
				new DefaultMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		MessageListener<String, String> listener = record -> {
			if ("plainFatal".equals(record.value())) {
				throw new AssertionError("fatal listener failure");
			}
			if ("plainReject".equals(record.value())) {
				throw new IllegalArgumentException("rejected");
			}
			adapter.onMessage(record, null, null);
		};
		MessageListenerContainer container = factory.createContainer("short.plain");
		container.setupMessageListener(
				new FilteringMessageListenerAdapter<>(listener, record -> "plainFilter".equals(record.value())));
		container.start();
		template.send("short.plain", "plainFilter", "plainFilter").get(10, TimeUnit.SECONDS);
		template.send("short.plain", "plainReject", "plainReject").get(10, TimeUnit.SECONDS);
		template.send("short.plain", "plainFail", "plainFail").get(10, TimeUnit.SECONDS);
		template.send("short.plain", "plainFatal", "plainFatal").get(10, TimeUnit.SECONDS);
		await().atMost(Duration.ofSeconds(30)).until(() -> !container.isRunning());
		assertThat(events.of("plainFilter")).containsExactly("stop");
		assertThat(events.of("plainReject")).containsExactly("ListenerExecutionFailedException", "stop");
		assertThat(events.of("plainFail")).startsWith("IllegalStateException", "stop").containsOnlyOnce("stop");
		assertThat(events.of("plainFatal")).containsExactly("AssertionError", "stop");
	}

	@Test
	@SuppressWarnings("removal")
	void observationHandlerFailureStillRollsBack(@Autowired KafkaTemplate<String, String> template,
			@Autowired ConcurrentKafkaListenerContainerFactory<String, String> factory,
			@Autowired ObservationEvents events) throws Exception {

		PlatformTransactionManager transactionManager = mock();
		MessageListenerContainer container = factory.createContainer("short.tx");
		container.getContainerProperties().setTransactionManager(transactionManager);
		container.setupMessageListener((MessageListener<String, String>) record -> { });
		container.start();
		template.send("short.tx", "badStop", "badStop").get(10, TimeUnit.SECONDS);
		template.send("short.tx", "badClose", "badClose").get(10, TimeUnit.SECONDS);
		verify(transactionManager, timeout(30_000).times(2)).commit(any());
		verify(transactionManager, times(2)).rollback(any());
		assertThat(events.of("badStop")).containsExactly("stop", "stop");
		container.stop();
	}

	void fail() {
		throw new IllegalStateException("listener failure");
	}

	@Configuration
	@EnableKafka
	static class Config {

		@Bean
		ProducerFactory<String, String> producerFactory(EmbeddedKafkaBroker broker) {
			return new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
					new StringSerializer(), new StringSerializer());
		}

		@Bean
		KafkaTemplate<String, String> template(ProducerFactory<String, String> producerFactory) {
			return new KafkaTemplate<>(producerFactory);
		}

		@Bean
		TaskScheduler taskScheduler() {
			return new ThreadPoolTaskScheduler();
		}

		@Bean
		Listeners listeners() {
			return new Listeners();
		}

		@Bean
		ObservationEvents observationEvents() {
			return new ObservationEvents();
		}

		@Bean
		ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
				EmbeddedKafkaBroker broker, ObservationEvents events, Listeners listeners,
				KafkaTemplate<String, String> template) {

			ObservationRegistry registry = ObservationRegistry.create();
			registry.observationConfig().observationHandler(events);
			Deserializer<String> failOnPoison = (topic, data) -> {
				String value = new String(data);
				if ("poison".equals(value)) {
					throw new IllegalArgumentException("cannot deserialize");
				}
				return value;
			};
			ConcurrentKafkaListenerContainerFactory<String, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(
					KafkaTestUtils.consumerProps(broker, "test", false),
					new StringDeserializer(), new ErrorHandlingDeserializer<>(failOnPoison)));
			factory.getContainerProperties().setObservationEnabled(true);
			factory.getContainerProperties().setObservationRegistry(registry);
			factory.setReplyTemplate(template);
			factory.setRecordFilterStrategy(record -> "filter".equals(record.value()));
			factory.setCommonErrorHandler(new DefaultErrorHandler(
					(record, exception) -> listeners.recovered.add(record.value()), new FixedBackOff(0, 0)));
			factory.setRecordInterceptor(listeners);
			return factory;
		}

	}

	static class ObservationEvents implements ObservationHandler<KafkaRecordReceiverContext> {

		private final Map<Object, List<String>> events = new ConcurrentHashMap<>();

		private final Set<Object> failedOnce = ConcurrentHashMap.newKeySet();

		@Override
		public boolean supportsContext(Observation.Context context) {
			return context instanceof KafkaRecordReceiverContext;
		}

		@Override
		public void onStart(KafkaRecordReceiverContext context) {
			if (context.getParentObservation() != null) {
				add(context, "nested in the previous observation");
			}
		}

		@Override
		public void onError(KafkaRecordReceiverContext context) {
			add(context, Objects.requireNonNull(context.getError()).getClass().getSimpleName());
			if (List.of("badHandler", "asyncFatal", "plainFatal").contains(context.getRecord().key())) {
				throw new IllegalStateException("observation handler failure");
			}
		}

		@Override
		public void onStop(KafkaRecordReceiverContext context) {
			add(context, "stop");
			failOnce(context, "badStop");
		}

		@Override
		public void onScopeClosed(KafkaRecordReceiverContext context) {
			failOnce(context, "badClose");
		}

		private void failOnce(KafkaRecordReceiverContext context, String key) {
			if (key.equals(context.getRecord().key()) && this.failedOnce.add(key)) {
				throw new IllegalStateException("observation handler failure");
			}
		}

		private void add(KafkaRecordReceiverContext context, String event) {
			this.events.computeIfAbsent(context.getRecord().key(), key -> new CopyOnWriteArrayList<>()).add(event);
		}

		List<String> of(String key) {
			return this.events.getOrDefault(key, List.of());
		}

	}

	static class BrokenFuture extends CompletableFuture<Void> {

		@Override
		public CompletableFuture<Void> whenComplete(BiConsumer<? super Void, ? super Throwable> action) {
			throw new UnsupportedOperationException("no callbacks");
		}

	}

	static class Listeners implements RecordInterceptor<String, String>, ApplicationListener<ConsumerStoppedEvent> {

		final List<String> received = new CopyOnWriteArrayList<>();

		final List<@Nullable Object> recovered = new CopyOnWriteArrayList<>();

		final CountDownLatch asyncReturned = new CountDownLatch(1);

		final CompletableFuture<Void> result = new CompletableFuture<>();

		final CompletableFuture<ConsumerStoppedEvent.Reason> recordsStopped = new CompletableFuture<>();

		@Override
		public @Nullable ConsumerRecord<String, String> intercept(ConsumerRecord<String, String> record,
				Consumer<String, String> consumer) {

			if ("asyncFatal".equals(record.value())) {
				throw new AssertionError("fatal interceptor failure");
			}
			if ("reject".equals(record.value()) || "badHandler".equals(record.value())) {
				throw new IllegalArgumentException("rejected");
			}
			return "skip".equals(record.value()) ? null : record;
		}

		@Override
		public void afterRecord(ConsumerRecord<String, String> record, Consumer<String, String> consumer) {
			if ("pending".equals(record.value())) {
				this.asyncReturned.countDown();
			}
		}

		@Override
		public void onApplicationEvent(ConsumerStoppedEvent event) {
			if ("records".equals(event.getContainer(MessageListenerContainer.class).getListenerId())) {
				this.recordsStopped.complete(event.getReason());
			}
		}

		@KafkaListener(id = "records", topics = "short.circuit")
		@SendTo("!{result}")
		@Nullable
		Object listen(String value) {
			this.received.add(value);
			if ("fatal".equals(value)) {
				throw new AssertionError("fatal listener failure");
			}
			if ("badSend".equals(value)) {
				return "not a valid topic";
			}
			return "badReply".equals(value) ? 42 : null;
		}

		@KafkaListener(id = "async", topics = "short.async")
		CompletableFuture<Void> async(String value) {
			return "asyncBroken".equals(value) ? new BrokenFuture() : this.result;
		}

		@RetryableTopic(attempts = "2", backOff = @BackOff(1000), kafkaTemplate = "template")
		@KafkaListener(id = "retry", topics = "short.retry")
		void retry(String value) {
		}

	}

}
