/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener.adapter;

import java.lang.reflect.Method;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import org.springframework.kafka.annotation.KafkaListenerAnnotationBeanPostProcessor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.GenericMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.BDDMockito.willReturn;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Abhishek Moondra
 * @author Kumar Gaurav
 * @author Tanishq Choudhary
 * @since 1.1.2
 *
 */
public class MessagingMessageListenerAdapterTests {

	@Test
	void testFallbackType() {
		final class MyAdapter extends MessagingMessageListenerAdapter<String, String>
				implements AcknowledgingMessageListener<String, String> {

			private MyAdapter() {
				super(null, null);
			}

			@Override
			public void onMessage(ConsumerRecord<String, String> data, Acknowledgment acknowledgment) {
				toMessagingMessage(data, acknowledgment, null);
			}

		}

		MyAdapter adapter = new MyAdapter();
		adapter.setFallbackType(String.class);
		RecordMessageConverter converter = mock(RecordMessageConverter.class);
		ConsumerRecord<String, String> cr = new ConsumerRecord<>("foo", 1, 1L, null, null);
		Acknowledgment ack = mock(Acknowledgment.class);
		willReturn(new GenericMessage<>("foo")).given(converter).toMessage(cr, ack, null, String.class);
		adapter.setMessageConverter(converter);
		adapter.onMessage(cr, ack);
		verify(converter).toMessage(cr, ack, null, String.class);
	}

	@Test
	public void testCompletableFutureReturn() throws NoSuchMethodException {

		Method method = getClass().getDeclaredMethod("future", String.class, Acknowledgment.class);
		testAsyncResult(method, "bar");
	}

	@Test
	public void testMonoReturn() throws NoSuchMethodException {

		Method method = getClass().getDeclaredMethod("mono", String.class, Acknowledgment.class);
		testAsyncResult(method, "baz");
	}

	private void testAsyncResult(Method method, String topic) {

		KafkaListenerAnnotationBeanPostProcessor<String, String> bpp = new KafkaListenerAnnotationBeanPostProcessor<>();
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				spy(new RecordMessagingMessageListenerAdapter<>(this, method));
		adapter.setHandlerMethod(
				new HandlerAdapter(bpp.getMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		ConsumerRecord<String, String> cr = new ConsumerRecord<>(topic, 0, 0L, null, "foo");
		Acknowledgment ack = mock(Acknowledgment.class);
		RecordMessageConverter converter = mock(RecordMessageConverter.class);
		willReturn(new GenericMessage<>("foo")).given(converter).toMessage(cr, ack, null, String.class);
		adapter.setMessageConverter(converter);
		adapter.onMessage(cr, ack, null);
		verify(adapter, times(1)).asyncSuccess(any(), any(), any(), anyBoolean());
		verify(adapter, times(1)).acknowledge(any());
	}

	@Test
	@SuppressWarnings("try")
	void asyncSuccessFailureIsReportedToObservation() throws NoSuchMethodException {

		KafkaListenerAnnotationBeanPostProcessor<String, String> bpp = new KafkaListenerAnnotationBeanPostProcessor<>();
		Method method = getClass().getDeclaredMethod("future", String.class, Acknowledgment.class);
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				spy(new RecordMessagingMessageListenerAdapter<>(this, method));
		adapter.setHandlerMethod(
				new HandlerAdapter(bpp.getMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		RuntimeException replyFailure = new RuntimeException("reply send failed");
		willThrow(replyFailure).given(adapter).asyncSuccess(any(), any(), any(), anyBoolean());
		AtomicReference<Throwable> observationError = new AtomicReference<>();
		ObservationRegistry observationRegistry = ObservationRegistry.create();
		observationRegistry.observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {

			@Override
			public boolean supportsContext(Observation.Context context) {
				return true;
			}

			@Override
			public void onError(Observation.Context context) {
				observationError.set(context.getError());
			}

		});
		adapter.setObservationRegistry(observationRegistry);
		ConsumerRecord<String, String> cr = new ConsumerRecord<>("foo", 0, 0L, null, "foo");
		Acknowledgment ack = mock(Acknowledgment.class);
		RecordMessageConverter converter = mock(RecordMessageConverter.class);
		willReturn(new GenericMessage<>("foo")).given(converter).toMessage(cr, ack, null, String.class);
		adapter.setMessageConverter(converter);
		Observation observation = Observation.start("obs", observationRegistry);
		try (Observation.Scope ignored = observation.openScope()) {
			adapter.onMessage(cr, ack, null);
		}
		assertThat(observationError.get()).isSameAs(replyFailure);
	}

	@Test
	void testMissingAck() throws NoSuchMethodException, SecurityException {
		KafkaListenerAnnotationBeanPostProcessor<String, String> bpp = new KafkaListenerAnnotationBeanPostProcessor<>();
		Method method = getClass().getDeclaredMethod("test", Acknowledgment.class);
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				new RecordMessagingMessageListenerAdapter<>(this, method);
		adapter.setHandlerMethod(
				new HandlerAdapter(bpp.getMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		assertThatExceptionOfType(ListenerExecutionFailedException.class).isThrownBy(() -> adapter.onMessage(
						new ConsumerRecord<>("foo", 0, 0L, null, "foo"), null, null))
				.withCauseExactlyInstanceOf(IllegalStateException.class)
				.withStackTraceContaining("MANUAL");
	}

	@Test
	void noOpAckWhenAcknowledgmentParameterIsNonNull() throws NoSuchMethodException {
		KafkaListenerAnnotationBeanPostProcessor<String, String> bpp = new KafkaListenerAnnotationBeanPostProcessor<>();
		Method method = getClass().getDeclaredMethod("testNonNullAck", Acknowledgment.class);
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				new RecordMessagingMessageListenerAdapter<>(this, method);
		adapter.setHandlerMethod(
				new HandlerAdapter(bpp.getMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		// A non-null Acknowledgment parameter must substitute a no-op ack, not fail with "No Acknowledgment available"
		assertThatNoException().isThrownBy(() -> adapter.onMessage(
				new ConsumerRecord<>("foo", 0, 0L, null, "foo"), null, null));
	}

	@Test
	void testSyncReplySendFailureIsThrownToTheContainer() throws NoSuchMethodException {
		KafkaListenerAnnotationBeanPostProcessor<String, String> bpp = new KafkaListenerAnnotationBeanPostProcessor<>();
		Method method = getClass().getDeclaredMethod("upperCase", String.class);
		RecordMessagingMessageListenerAdapter<String, String> adapter =
				new RecordMessagingMessageListenerAdapter<>(this, method);
		adapter.setHandlerMethod(
				new HandlerAdapter(bpp.getMessageHandlerMethodFactory().createInvocableHandlerMethod(this, method)));
		KafkaTemplate<String, String> replyTemplate = mock();
		willThrow(new IllegalStateException("send failed")).given(replyTemplate).send(any(Message.class));
		adapter.setReplyTemplate(replyTemplate);
		adapter.setReplyTopic("replies");
		assertThatExceptionOfType(IllegalStateException.class)
				.isThrownBy(() -> adapter.onMessage(new ConsumerRecord<>("requests", 0, 0L, null, "payload"),
						null, null))
				.withMessage("send failed");
	}

	public String upperCase(String data) {

		return data.toUpperCase();
	}

	public void test(@Nullable Acknowledgment ack) {

	}

	public void testNonNullAck(@NonNull Acknowledgment ack) {

	}

	public CompletableFuture<String> future(String data, Acknowledgment ack) {

		return CompletableFuture.completedFuture("processed" + data);
	}

	public Mono<String> mono(String data, Acknowledgment ack) {

		return Mono.just(data);
	}

}
