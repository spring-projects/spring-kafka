/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.requestreply;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import java.util.regex.Pattern;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Deserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaProducerException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.GenericMessageListenerContainer;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.adapter.ReplyHeadersConfigurer;
import org.springframework.kafka.support.JsonKafkaHeaderMapper;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SimpleKafkaHeaderMapper;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.kafka.support.converter.MessagingMessageConverter;
import org.springframework.kafka.support.converter.StringJacksonJsonMessageConverter;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.messaging.Message;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Nathan Xu
 * @author Soby Chacko
 * @author Mikhail Polivakha
 * @author Ngoc Nhan
 * @author OhKyu Chan
 * @author Minju Kim
 * @author Mohit Gupta
 * @author WooSeung Kim
 * @author Aryan Mori
 *
 * @since 2.1.3
 *
 */
@SpringJUnitConfig
@DirtiesContext
@EmbeddedKafka(partitions = 5, topics = {
		ReplyingKafkaTemplateTests.A_REPLY, ReplyingKafkaTemplateTests.A_REQUEST,
		ReplyingKafkaTemplateTests.B_REPLY, ReplyingKafkaTemplateTests.B_REQUEST,
		ReplyingKafkaTemplateTests.C_REPLY, ReplyingKafkaTemplateTests.C_REQUEST,
		ReplyingKafkaTemplateTests.D_REPLY, ReplyingKafkaTemplateTests.D_REQUEST,
		ReplyingKafkaTemplateTests.E_REPLY, ReplyingKafkaTemplateTests.E_REQUEST,
		ReplyingKafkaTemplateTests.F_REPLY, ReplyingKafkaTemplateTests.F_REQUEST,
		ReplyingKafkaTemplateTests.G_REPLY, ReplyingKafkaTemplateTests.G_REQUEST,
		ReplyingKafkaTemplateTests.H_REPLY, ReplyingKafkaTemplateTests.H_REQUEST,
		ReplyingKafkaTemplateTests.I_REPLY, ReplyingKafkaTemplateTests.I_REQUEST,
		ReplyingKafkaTemplateTests.J_REPLY, ReplyingKafkaTemplateTests.J_REQUEST,
		ReplyingKafkaTemplateTests.K_REPLY, ReplyingKafkaTemplateTests.K_REQUEST,
		ReplyingKafkaTemplateTests.L_REPLY, ReplyingKafkaTemplateTests.L_REQUEST,
		ReplyingKafkaTemplateTests.M_REPLY, ReplyingKafkaTemplateTests.M_REQUEST,
		ReplyingKafkaTemplateTests.CUSTOM_REPLY_HEADER_REPLY, ReplyingKafkaTemplateTests.CUSTOM_REPLY_HEADER_REQUEST,
		ReplyingKafkaTemplateTests.CUSTOM_REPLY_HEADER_WITH_PARTITION_REPLY, ReplyingKafkaTemplateTests.CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST
})
public class ReplyingKafkaTemplateTests {

	public static final String A_REPLY = "aReply";

	public static final String A_REQUEST = "aRequest";

	public static final String B_REPLY = "bReply";

	public static final String B_REQUEST = "bRequest";

	public static final String C_REPLY = "cReply";

	public static final String C_REQUEST = "cRequest";

	public static final String D_REPLY = "dReply";

	public static final String D_REQUEST = "dRequest";

	public static final String E_REPLY = "eReply";

	public static final String E_REQUEST = "eRequest";

	public static final String F_REPLY = "fReply";

	public static final String F_REQUEST = "fRequest";

	public static final String G_REPLY = "gReply";

	public static final String G_REQUEST = "gRequest";

	public static final String H_REPLY = "hReply";

	public static final String H_REQUEST = "hRequest";

	public static final String I_REPLY = "iReply";

	public static final String I_REQUEST = "iRequest";

	public static final String J_REPLY = "jReply";

	public static final String J_REQUEST = "jRequest";

	public static final String K_REPLY = "kReply";

	public static final String K_REQUEST = "kRequest";

	public static final String L_REPLY = "lReply";

	public static final String L_REQUEST = "lRequest";

	public static final String M_REPLY = "mReply";

	public static final String M_REQUEST = "mRequest";

	public static final String CUSTOM_REPLY_HEADER_REPLY = "CUSTOM_REPLY_HEADER_REPLY";

	public static final String CUSTOM_REPLY_HEADER_REQUEST = "CUSTOM_REPLY_HEADER_REQUEST";

	public static final String CUSTOM_REPLY_HEADER_WITH_PARTITION_REPLY = "CUSTOM_REPLY_HEADER_WITH_PARTITION_REPLY";

	public static final String CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST = "CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST";

	@Autowired
	private EmbeddedKafkaBroker embeddedKafka;

	public String testName;

	@Autowired
	private Config config;

	@Autowired
	private KafkaListenerEndpointRegistry registry;

	@BeforeEach
	public void captureTestName(TestInfo info) {
		this.testName = info.getTestMethod().get().getName();
	}

	@Test
	public void testGood() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(A_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			headers.add("baz", "buz".getBytes());
			ProducerRecord<Integer, String> record = new ProducerRecord<>(A_REQUEST, null, null, 1, "foo", headers);
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
			assertThat(consumerRecord.key()).isEqualTo(1);
			Map<String, Object> receivedHeaders = new HashMap<>();
			new JsonKafkaHeaderMapper().toHeaders(consumerRecord.headers(), receivedHeaders);
			assertThat(receivedHeaders).containsKey("baz");
			assertThat(receivedHeaders).hasSize(2);
			assertThat(this.registry.getListenerContainer(A_REQUEST).getContainerProperties().isMissingTopicsFatal())
					.isFalse();
			ProducerRecord<Integer, String> record2 =
					new ProducerRecord<>(A_REQUEST, null, null, null, "slow", headers);
			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> template.sendAndReceive(record2, Duration.ZERO).get(10, TimeUnit.SECONDS))
					.withCauseExactlyInstanceOf(KafkaReplyTimeoutException.class);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testGoodWithMessage() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(A_REPLY);
		try {
			template.setMessageConverter(new StringJacksonJsonMessageConverter());
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			RequestReplyMessageFuture<Integer, String> fut = template
					.sendAndReceive(MessageBuilder.withPayload("foo")
							.setHeader(KafkaHeaders.TOPIC, A_REQUEST)
							.build());
			fut.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			Message<?> reply = fut.get(30, TimeUnit.SECONDS);
			assertThat(reply.getPayload()).isEqualTo("FOO");

			RequestReplyTypedMessageFuture<Integer, String, Foo> fooFut = template.sendAndReceive(
						MessageBuilder.withPayload("getAFoo")
						.setHeader(KafkaHeaders.TOPIC, A_REQUEST)
						.build(),
					new ParameterizedTypeReference<Foo>() {
					});
			fooFut.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			@SuppressWarnings("unchecked")
			Message<Foo> typed = fooFut.get(30, TimeUnit.SECONDS);
			assertThat(typed.getPayload().getBar()).isEqualTo("baz");

			RequestReplyTypedMessageFuture<Integer, String, List<Foo>> foosFut = template.sendAndReceive(
						MessageBuilder.withPayload("getFoos")
						.setHeader(KafkaHeaders.TOPIC, A_REQUEST)
						.build(),
					new ParameterizedTypeReference<List<Foo>>() {
					});
			foosFut.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			@SuppressWarnings("unchecked")
			Message<List<Foo>> typedFoos = foosFut.get(30, TimeUnit.SECONDS);
			List<Foo> foos = typedFoos.getPayload();
			assertThat(foos).hasSize(2);
			assertThat(foos.get(0).getBar()).isEqualTo("baz");
			assertThat(foos.get(1).getBar()).isEqualTo("qux");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	void userDefinedException() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(L_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			template.setReplyErrorChecker(record -> {
				org.apache.kafka.common.header.Header error = record.headers().lastHeader("serverSentAnError");
				if (error != null) {
					return new IllegalStateException(new String(error.value()));
				}
				else {
					return null;
				}
			});
			ProducerRecord<Integer, String> record = new ProducerRecord<>(L_REQUEST, null, null, null, "foo", null);
			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> template.sendAndReceive(record).get(10, TimeUnit.SECONDS))
					.withCauseExactlyInstanceOf(IllegalStateException.class)
					.withMessageContaining("user error");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	void testConsumerRecord() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(K_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			ProducerRecord<Integer, String> record = new ProducerRecord<>(K_REQUEST, null, null, null, "foo", headers);
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testBadDeserialize() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(J_REPLY, true);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			headers.add("baz", "buz".getBytes());
			ProducerRecord<Integer, String> record = new ProducerRecord<>(J_REQUEST, null, null, null, "foo", headers);
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			assertThatExceptionOfType(ExecutionException.class).isThrownBy(() -> future.get(10, TimeUnit.SECONDS))
					.withCauseExactlyInstanceOf(DeserializationException.class);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testMultiListenerMessageReturn() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(C_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(C_REQUEST, "foo");
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_TOPIC, C_REPLY.getBytes()));
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testHandlerReturn() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(I_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(I_REQUEST, "foo");
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_TOPIC, I_REPLY.getBytes()));
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testCustomReplyTopicHeaderIsNotDuplicated() throws Exception {
		String customReplyHeaderName = "X-Custom-Reply-Header";
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(CUSTOM_REPLY_HEADER_REPLY);
		template.setReplyTopicHeaderName(customReplyHeaderName);
		try {
			Message<String> message = MessageBuilder.withPayload("expected_message")
					.setHeader(customReplyHeaderName, CUSTOM_REPLY_HEADER_REPLY)
					.setHeader(KafkaHeaders.TOPIC, CUSTOM_REPLY_HEADER_REQUEST)
					.build();

			RequestReplyMessageFuture<Integer, String> future = template.sendAndReceive(message, Duration.ofSeconds(30));
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			Message<?> resultingMessage = future.get(30, TimeUnit.SECONDS);

			assertThat(resultingMessage.getPayload()).isEqualTo("OK");
			assertThat(resultingMessage.getHeaders()).containsEntry("originalPayload", "expected_message");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testCustomReplyHeadersAreNotDuplicated() throws Exception {
		String customReplyTopicHeaderName = "X-Custom-Reply-Header";
		String customReplyPartitionHeaderName = "X-Custom-Reply-Partition";
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(CUSTOM_REPLY_HEADER_WITH_PARTITION_REPLY);
		template.setReplyTopicHeaderName(customReplyTopicHeaderName);
		template.setReplyPartitionHeaderName(customReplyPartitionHeaderName);

		try {
			Message<String> message = MessageBuilder.withPayload("expected_message")
					.setHeader(customReplyTopicHeaderName, CUSTOM_REPLY_HEADER_REPLY)
					.setHeader(customReplyPartitionHeaderName, "test-partition")
					.setHeader(KafkaHeaders.TOPIC, CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST)
					.build();

			RequestReplyMessageFuture<Integer, String> future = template.sendAndReceive(message, Duration.ofSeconds(30));
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			Message<?> resultingMessage = future.get(30, TimeUnit.SECONDS);

			assertThat(resultingMessage.getPayload()).isEqualTo("OK");
			assertThat(resultingMessage.getHeaders()).containsEntry("originalPayload", "expected_message");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testMessageReturnNoHeadersProvidedByListener() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(H_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(H_REQUEST, "foo");
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_TOPIC, H_REPLY.getBytes()));
			byte[] four = new byte[4];
			four[3] = 4;
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_PARTITION, four));
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
			assertThat(consumerRecord.partition()).isEqualTo(4);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testGoodDefaultReplyHeaders() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(
				new TopicPartitionOffset(A_REPLY, 3));
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(A_REQUEST, "bar");
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("BAR");
			assertThat(consumerRecord.partition()).isEqualTo(3);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testGoodDefaultReplyHeadersStringCorrelation() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(
				new TopicPartitionOffset(A_REPLY, 3));
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			template.setBinaryCorrelation(false);
			ProducerRecord<Integer, String> record = new ProducerRecord<>(A_REQUEST, "bar");
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("BAR");
			assertThat(consumerRecord.partition()).isEqualTo(3);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testGoodSamePartition() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(A_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(A_REQUEST, 2, null, "baz");
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_TOPIC, A_REPLY.getBytes()));
			record.headers()
					.add(new RecordHeader(KafkaHeaders.REPLY_PARTITION, new byte[] { 0, 0, 0, 2 }));
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("BAZ");
			assertThat(consumerRecord.partition()).isEqualTo(2);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testGoodWithSimpleMapper() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(B_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			headers.add("baz", "buz".getBytes());
			ProducerRecord<Integer, String> record = new ProducerRecord<>(B_REQUEST, null, null, null, "qux", headers);
			record.headers().add(new RecordHeader(KafkaHeaders.REPLY_TOPIC, B_REPLY.getBytes()));
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("qUX");
			Map<String, Object> receivedHeaders = new HashMap<>();
			new JsonKafkaHeaderMapper().toHeaders(consumerRecord.headers(), receivedHeaders);
			assertThat(receivedHeaders).containsKey("qux");
			assertThat(receivedHeaders).doesNotContainKey("baz");
			assertThat(receivedHeaders).hasSize(2);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testAggregateNormal() throws Exception {
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = aggregatingTemplate(
				new TopicPartitionOffset(D_REPLY, 0), 3, new AtomicInteger());
		try {
			template.setCorrelationHeaderName("customCorrelation");
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(D_REQUEST, null, null, null, "foo");
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> future =
					template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> consumerRecord =
					future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value().size()).isEqualTo(3);
			Iterator<ConsumerRecord<Integer, String>> iterator = consumerRecord.value().iterator();
			String value1 = iterator.next().value();
			assertThat(value1).isIn("fOO", "FOO", "Foo");
			String value2 = iterator.next().value();
			assertThat(value2).isIn("fOO", "FOO", "Foo");
			assertThat(value2).isNotSameAs(value1);
			String value3 = iterator.next().value();
			assertThat(value3).isIn("fOO", "FOO", "Foo");
			assertThat(value3).isNotSameAs(value1);
			assertThat(value3).isNotSameAs(value2);
			assertThat(consumerRecord.topic()).isEqualTo(AggregatingReplyingKafkaTemplate.AGGREGATED_RESULTS_TOPIC);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testAggregateNormalStringCorrelation() throws Exception {
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = aggregatingTemplate(
				new TopicPartitionOffset(D_REPLY, 0), 3, new AtomicInteger());
		try {
			template.setCorrelationHeaderName("customCorrelation");
			template.setBinaryCorrelation(false);
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			ProducerRecord<Integer, String> record = new ProducerRecord<>(D_REQUEST, null, null, null, "foo");
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> future =
					template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> consumerRecord =
					future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value().size()).isEqualTo(3);
			Iterator<ConsumerRecord<Integer, String>> iterator = consumerRecord.value().iterator();
			String value1 = iterator.next().value();
			assertThat(value1).isIn("fOO", "FOO", "Foo");
			String value2 = iterator.next().value();
			assertThat(value2).isIn("fOO", "FOO", "Foo");
			assertThat(value2).isNotSameAs(value1);
			String value3 = iterator.next().value();
			assertThat(value3).isIn("fOO", "FOO", "Foo");
			assertThat(value3).isNotSameAs(value1);
			assertThat(value3).isNotSameAs(value2);
			assertThat(consumerRecord.topic()).isEqualTo(AggregatingReplyingKafkaTemplate.AGGREGATED_RESULTS_TOPIC);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings("unchecked")
	@Test
	@Disabled("time sensitive")
	public void testAggregateTimeout() throws Exception {
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = aggregatingTemplate(
				new TopicPartitionOffset(E_REPLY, 0), 4, new AtomicInteger());
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(5));
			template.setCorrelationHeaderName("customCorrelation");
			ProducerRecord<Integer, String> record = new ProducerRecord<>(E_REQUEST, null, null, null, "foo");
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> future =
					template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			try {
				future.get(30, TimeUnit.SECONDS);
				fail("Expected Exception");
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw e;
			}
			catch (ExecutionException e) {
				assertThat(e)
					.hasCauseExactlyInstanceOf(KafkaReplyTimeoutException.class)
					.hasMessageContaining("Reply timed out");
			}
			Thread.sleep(10_000);
			assertThat(KafkaTestUtils.getPropertyValue(template, "futures", Map.class)).isEmpty();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).isEmpty();
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testAggregateTimeoutPartial() throws Exception {
		AtomicInteger releaseCount = new AtomicInteger();
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = aggregatingTemplate(
				new TopicPartitionOffset(F_REPLY, 0), 4, releaseCount);
		template.setReturnPartialOnTimeout(true);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(5));
			template.setCorrelationHeaderName("customCorrelation");
			ProducerRecord<Integer, String> record = new ProducerRecord<>(F_REQUEST, null, null, null, "foo");
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> future =
					template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> consumerRecord =
					future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value().size()).isEqualTo(3);
			Iterator<ConsumerRecord<Integer, String>> iterator = consumerRecord.value().iterator();
			String value1 = iterator.next().value();
			assertThat(value1).isIn("fOO", "FOO", "Foo");
			String value2 = iterator.next().value();
			assertThat(value2).isIn("fOO", "FOO", "Foo");
			assertThat(value2).isNotSameAs(value1);
			String value3 = iterator.next().value();
			assertThat(value3).isIn("fOO", "FOO", "Foo");
			assertThat(value3).isNotSameAs(value1);
			assertThat(value3).isNotSameAs(value2);
			assertThat(consumerRecord.topic())
					.isEqualTo(AggregatingReplyingKafkaTemplate.PARTIAL_RESULTS_AFTER_TIMEOUT_TOPIC);
			assertThat(releaseCount.get()).isEqualTo(4);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void testAggregateTimeoutPartialStringCorrelation() throws Exception {
		AtomicInteger releaseCount = new AtomicInteger();
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = aggregatingTemplate(
				new TopicPartitionOffset(F_REPLY, 0), 4, releaseCount);
		template.setReturnPartialOnTimeout(true);
		template.setBinaryCorrelation(false);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(5));
			template.setCorrelationHeaderName("customCorrelation");
			ProducerRecord<Integer, String> record = new ProducerRecord<>(F_REQUEST, null, null, null, "foo");
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> future =
					template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> consumerRecord =
					future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value().size()).isEqualTo(3);
			Iterator<ConsumerRecord<Integer, String>> iterator = consumerRecord.value().iterator();
			String value1 = iterator.next().value();
			assertThat(value1).isIn("fOO", "FOO", "Foo");
			String value2 = iterator.next().value();
			assertThat(value2).isIn("fOO", "FOO", "Foo");
			assertThat(value2).isNotSameAs(value1);
			String value3 = iterator.next().value();
			assertThat(value3).isIn("fOO", "FOO", "Foo");
			assertThat(value3).isNotSameAs(value1);
			assertThat(value3).isNotSameAs(value2);
			assertThat(consumerRecord.topic())
					.isEqualTo(AggregatingReplyingKafkaTemplate.PARTIAL_RESULTS_AFTER_TIMEOUT_TOPIC);
			assertThat(releaseCount.get()).isEqualTo(4);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	public void testAggregateOrphansNotStored() throws Exception {
		GenericMessageListenerContainer container = mock(GenericMessageListenerContainer.class);
		ContainerProperties properties = new ContainerProperties("two");
		properties.setAckMode(AckMode.MANUAL);
		given(container.getContainerProperties()).willReturn(properties);
		ProducerFactory pf = mock(ProducerFactory.class);
		Producer producer = mock(Producer.class);
		given(pf.createProducer()).willReturn(producer);
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		willAnswer(invocation -> {
			ProducerRecord rec = invocation.getArgument(0);
			correlation.set(rec.headers().lastHeader(KafkaHeaders.CORRELATION_ID).value());
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		AggregatingReplyingKafkaTemplate template = new AggregatingReplyingKafkaTemplate(pf, container,
				(list, timeout) -> true);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.start();
		List<ConsumerRecord> records = new ArrayList<>();
		ConsumerRecord record = new ConsumerRecord("two", 0, 0L, null, "test1");
		RequestReplyFuture future = template.sendAndReceive(new ProducerRecord("one", null, "test"));
		record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
		records.add(record);
		Consumer consumer = mock(Consumer.class);
		template.onMessage(records, consumer);
		assertThat(future.get(10, TimeUnit.SECONDS)).isNotNull();
		assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).hasSize(0);
		Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
		offsets.put(new TopicPartition("two", 0), new OffsetAndMetadata(1));
		verify(consumer).commitSync(offsets, Duration.ofSeconds(30));
		// simulate redelivery after completion
		template.onMessage(records, consumer);
		assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).hasSize(0);
		template.stop();
		template.destroy();
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateExtraReplyInSameBatchDoesNotStopCommits() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, new AtomicReference<>(), 2);
		try {
			RequestReplyFuture first = template.sendAndReceive(new ProducerRecord("requests", null, "first"));
			List<ConsumerRecord> records = new ArrayList<>();
			for (String value : List.of("a", "b", "c")) {
				ConsumerRecord record = new ConsumerRecord("replies", 0, records.size(), null, value);
				record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
				records.add(record);
			}
			Consumer consumer = mock();
			template.onMessage(records, consumer);
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> result =
					(ConsumerRecord) first.get(10, TimeUnit.SECONDS);
			assertThat(result.value()).extracting(ConsumerRecord::value).containsExactly("a", "b");
			RequestReplyFuture second = template.sendAndReceive(new ProducerRecord("requests", null, "second"));
			records.clear();
			for (String value : List.of("d", "e")) {
				ConsumerRecord record = new ConsumerRecord("replies", 0, records.size() + 3L, null, value);
				record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
				records.add(record);
			}
			template.onMessage(records, consumer);
			assertThat(second.get(10, TimeUnit.SECONDS)).isNotNull();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).isEmpty();
			verify(consumer).commitSync(Map.of(new TopicPartition("replies", 0), new OffsetAndMetadata(5)),
					Duration.ofSeconds(30));
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateReleasedRepliesAreNotLostToTimeoutDuringLaterCommit() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AtomicReference<Runnable> timeout = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, timeout, 1);
		try {
			RequestReplyFuture first = template.sendAndReceive(new ProducerRecord("requests", null, "first"));
			ConsumerRecord firstReply = new ConsumerRecord("replies", 0, 0L, null, "first reply");
			firstReply.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			Runnable firstTimeout = timeout.get();
			template.sendAndReceive(new ProducerRecord("requests", null, "second"));
			ConsumerRecord secondReply = new ConsumerRecord("replies", 0, 1L, null, "second reply");
			secondReply.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			Consumer consumer = mock();
			AtomicInteger commits = new AtomicInteger();
			willAnswer(invocation -> {
				// the first request times out while the second release is committed
				if (commits.incrementAndGet() == 2) {
					firstTimeout.run();
				}
				return null;
			}).given(consumer).commitSync(anyMap(), any(Duration.class));
			template.onMessage(List.of(firstReply, secondReply), consumer);
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> result =
					(ConsumerRecord) first.get(10, TimeUnit.SECONDS);
			assertThat(result.value()).extracting(ConsumerRecord::value).containsExactly("first reply");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateReleasedFutureIsCompletedOutsideTheAggregationLock() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AtomicReference<Runnable> timeout = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, timeout, 1);
		try {
			RequestReplyFuture first = template.sendAndReceive(new ProducerRecord("requests", null, "first"));
			byte[] firstCorrelation = correlation.get();
			RequestReplyFuture second = template.sendAndReceive(new ProducerRecord("requests", null, "second"));
			Runnable secondTimeout = timeout.get();
			AtomicReference<Throwable> seenByCallback = new AtomicReference<>();
			first.whenComplete((result, ex) -> {
				// a callback on the listener thread that waits for another request to time out
				new Thread(secondTimeout).start();
				try {
					second.get(10, TimeUnit.SECONDS);
				}
				catch (Exception e) {
					seenByCallback.set(e instanceof ExecutionException ? e.getCause() : e);
				}
			});
			ConsumerRecord record = new ConsumerRecord("replies", 0, 0L, null, "reply");
			record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, firstCorrelation));
			Consumer consumer = mock();
			template.onMessage(List.of(record), consumer);
			assertThat(seenByCallback.get()).isInstanceOf(KafkaReplyTimeoutException.class);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateReleaseIsRetriedWhenTheCommitFails() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, new AtomicReference<>(), 1);
		try {
			RequestReplyFuture future = template.sendAndReceive(new ProducerRecord("requests", null, "request"));
			ConsumerRecord record = new ConsumerRecord("replies", 0, 0L, null, "reply");
			record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			Consumer consumer = mock();
			willThrow(new IllegalStateException("commit failed")).willDoNothing().given(consumer)
					.commitSync(anyMap(), any(Duration.class));
			assertThatIllegalStateException().isThrownBy(() -> template.onMessage(List.of(record), consumer));
			assertThat(future.isDone()).isFalse();
			// the error handler redelivers the batch, which holds the whole group
			template.onMessage(List.of(record), consumer);
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> result =
					(ConsumerRecord) future.get(10, TimeUnit.SECONDS);
			assertThat(result.value()).extracting(ConsumerRecord::value).containsExactly("reply");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateExtraReplyOnAnotherThreadDuringReleaseIsLate() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, new AtomicReference<>(), 3);
		try {
			RequestReplyFuture future = template.sendAndReceive(new ProducerRecord("requests", null, "request"));
			List<ConsumerRecord> records = new ArrayList<>();
			for (String value : List.of("a", "b", "c", "d", "e")) {
				int index = records.size();
				ConsumerRecord record = new ConsumerRecord("replies", index / 3, index % 3, null, value);
				record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
				records.add(record);
			}
			Consumer consumer = mock();
			AtomicReference<Thread> other = new AtomicReference<>();
			// another consumer thread gets two more replies before the released future is completed
			onReplyDelivery(template, () -> {
				if (other.get() == null) {
					other.set(new Thread(() -> template.onMessage(records.subList(3, 5), consumer)));
					other.get().start();
					try {
						other.get().join(10_000);
					}
					catch (InterruptedException e) {
						Thread.currentThread().interrupt();
					}
				}
			});
			template.onMessage(records.subList(0, 3), consumer);
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> result =
					(ConsumerRecord) future.get(10, TimeUnit.SECONDS);
			assertThat(result.value()).extracting(ConsumerRecord::value).containsExactly("a", "b", "c");
			assertThat(other.get().isAlive()).isFalse();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).isEmpty();
			assertThat(KafkaTestUtils.getPropertyValue(template, "released", Set.class)).isEmpty();
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateReleaseIsRetriedWhenTheDeliveryFails() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, new AtomicReference<>(), 1);
		try {
			RequestReplyFuture future = template.sendAndReceive(new ProducerRecord("requests", null, "request"));
			ConsumerRecord record = new ConsumerRecord("replies", 0, 0L, null, "reply");
			record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			Consumer consumer = mock();
			AtomicInteger deliveries = new AtomicInteger();
			onReplyDelivery(template, () -> {
				if (deliveries.incrementAndGet() == 1) {
					throw new IllegalStateException("delivery failed");
				}
			});
			assertThatIllegalStateException().isThrownBy(() -> template.onMessage(List.of(record), consumer));
			assertThat(future.isDone()).isFalse();
			// the error handler redelivers the batch, which holds the whole group
			template.onMessage(List.of(record), consumer);
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> result =
					(ConsumerRecord) future.get(10, TimeUnit.SECONDS);
			assertThat(result.value()).extracting(ConsumerRecord::value).containsExactly("reply");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	void replyFutureCompletesExceptionallyWhenReplyErrorCheckerThrows() throws Exception {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		ProducerFactory<Integer, String> pf = mock();
		Producer<Integer, String> producer = mock();
		willAnswer(invocation -> {
			ProducerRecord<Integer, String> rec = invocation.getArgument(0);
			correlation.set(rec.headers().lastHeader(KafkaHeaders.CORRELATION_ID).value());
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		given(pf.createProducer()).willReturn(producer);
		GenericMessageListenerContainer<Integer, String> container = mock();
		given(container.getContainerProperties()).willReturn(new ContainerProperties("replies"));
		given(container.getListenerId()).willReturn("replies");
		ReplyingKafkaTemplate<Integer, String, String> template = new ReplyingKafkaTemplate<>(pf, container);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.setReplyErrorChecker(record -> {
			org.apache.kafka.common.header.Header error = record.headers().lastHeader("serverSentAnError");
			return error != null ? new IllegalStateException(new String(error.value())) : null;
		});
		template.start();
		try {
			RequestReplyFuture<Integer, String, String> failed =
					template.sendAndReceive(new ProducerRecord<>("requests", 0, 1, "request1"));
			ConsumerRecord<Integer, String> badReply = new ConsumerRecord<>("replies", 0, 0L, null, "reply1");
			badReply.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			badReply.headers().add(new RecordHeader("serverSentAnError", null));
			RequestReplyFuture<Integer, String, String> successful =
					template.sendAndReceive(new ProducerRecord<>("requests", 0, 1, "request2"));
			ConsumerRecord<Integer, String> goodReply = new ConsumerRecord<>("replies", 0, 1L, null, "reply2");
			goodReply.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));

			template.onMessage(List.of(badReply, goodReply));

			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> failed.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(NullPointerException.class);
			assertThat(successful.get(10, TimeUnit.SECONDS)).isSameAs(goodReply);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void aggregateFutureCompletesExceptionallyWhenReleaseStrategyThrowsOnTimeout() {
		AtomicReference<byte[]> correlation = new AtomicReference<>();
		AtomicReference<Runnable> timeout = new AtomicReference<>();
		IllegalStateException strategyFailure = new IllegalStateException("release strategy failed");
		AggregatingReplyingKafkaTemplate template = mockAggregatingTemplate(correlation, timeout,
				(list, isTimeout) -> {
					if (isTimeout) {
						throw strategyFailure;
					}
					return false;
				});
		template.setReturnPartialOnTimeout(true);
		try {
			RequestReplyFuture future = template.sendAndReceive(new ProducerRecord("requests", null, "request"));
			ConsumerRecord record = new ConsumerRecord("replies", 0, 0L, null, "reply");
			record.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlation.get()));
			Consumer consumer = mock();
			template.onMessage(List.of(record), consumer);

			assertThatIllegalStateException().isThrownBy(() -> timeout.get().run()).isSameAs(strategyFailure);

			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> future.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(KafkaReplyTimeoutException.class);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	private static void onReplyDelivery(ReplyingKafkaTemplate<?, ?, ?> template, Runnable action) {
		ObservationRegistry observationRegistry = ObservationRegistry.create();
		observationRegistry.observationConfig().observationHandler(new ObservationHandler<Observation.Context>() {

			@Override
			public boolean supportsContext(Observation.Context context) {
				return context instanceof KafkaRecordReceiverContext;
			}

			@Override
			public void onStart(Observation.Context context) {
				action.run();
			}

		});
		template.setObservationRegistry(observationRegistry);
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	private AggregatingReplyingKafkaTemplate mockAggregatingTemplate(AtomicReference<byte[]> correlation,
			AtomicReference<Runnable> timeout, int releaseSize) {

		return mockAggregatingTemplate(correlation, timeout, (list, isTimeout) -> list.size() == releaseSize);
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	private AggregatingReplyingKafkaTemplate mockAggregatingTemplate(AtomicReference<byte[]> correlation,
			AtomicReference<Runnable> timeout, BiPredicate<List<ConsumerRecord>, Boolean> releaseStrategy) {

		GenericMessageListenerContainer container = mock();
		ContainerProperties properties = new ContainerProperties("replies");
		properties.setAckMode(AckMode.MANUAL);
		given(container.getContainerProperties()).willReturn(properties);
		given(container.getListenerId()).willReturn("replies");
		ProducerFactory pf = mock();
		Producer producer = mock();
		given(pf.createProducer()).willReturn(producer);
		willAnswer(invocation -> {
			ProducerRecord rec = invocation.getArgument(0);
			correlation.set(rec.headers().lastHeader(KafkaHeaders.CORRELATION_ID).value());
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		TaskScheduler scheduler = mock();
		given(scheduler.schedule(any(Runnable.class), any(Instant.class))).willAnswer(invocation -> {
			timeout.set(invocation.getArgument(0));
			ScheduledFuture<?> scheduled = mock();
			return scheduled;
		});
		AggregatingReplyingKafkaTemplate template = new AggregatingReplyingKafkaTemplate(pf, container,
				releaseStrategy);
		template.setTaskScheduler(scheduler);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.start();
		return template;
	}

	public ReplyingKafkaTemplate<Integer, String, String> createTemplate(String topic) throws Exception {
		return createTemplate(topic, false);
	}

	public ReplyingKafkaTemplate<Integer, String, String> createTemplate(String topic, boolean badDeser)
			throws Exception {

		ContainerProperties containerProperties = new ContainerProperties(topic);
		final CountDownLatch latch = new CountDownLatch(1);
		containerProperties.setConsumerRebalanceListener(new ConsumerRebalanceListener() {

			@Override
			public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
				// no op
			}

			@Override
			public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
				latch.countDown();
			}

		});
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(embeddedKafka, this.testName, false);
		if (badDeser) {
			consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
			consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, BadDeser.class);
		}
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
		KafkaMessageListenerContainer<Integer, String> container = new KafkaMessageListenerContainer<>(cf,
				containerProperties);
		container.setBeanName(this.testName);
		ReplyingKafkaTemplate<Integer, String, String> template =
				new ReplyingKafkaTemplate<>(this.config.pf(), container);
		template.setSharedReplyTopic(true);
		template.start();
		assertThat(template.waitForAssignment(Duration.ofSeconds(30))).isTrue();
		assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
		assertThat(template.getAssignedReplyTopicPartitions()).hasSize(5);
		assertThat(template.getAssignedReplyTopicPartitions().iterator().next().topic()).isEqualTo(topic);
		return template;
	}

	public ReplyingKafkaTemplate<Integer, String, String> createTemplate(TopicPartitionOffset topic)
			throws InterruptedException {

		ContainerProperties containerProperties = new ContainerProperties(topic);
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(embeddedKafka, this.testName, false);
		DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
		KafkaMessageListenerContainer<Integer, String> container = new KafkaMessageListenerContainer<>(cf,
				containerProperties);
		container.setBeanName(this.testName);
		ReplyingKafkaTemplate<Integer, String, String> template = new ReplyingKafkaTemplate<>(this.config.pf(),
				container);
		template.setSharedReplyTopic(true);
		template.start();
		assertThat(template.waitForAssignment(Duration.ofSeconds(30))).isTrue();
		assertThat(template.getAssignedReplyTopicPartitions()).hasSize(1);
		assertThat(template.getAssignedReplyTopicPartitions().iterator().next().topic()).isEqualTo(topic.getTopic());
		return template;
	}

	public AggregatingReplyingKafkaTemplate<Integer, String, String> aggregatingTemplate(
			TopicPartitionOffset topic, int releaseSize, AtomicInteger releaseCount) {

		ContainerProperties containerProperties = new ContainerProperties(topic);
		containerProperties.setAckMode(AckMode.MANUAL_IMMEDIATE);
		Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(embeddedKafka, this.testName, false);
		DefaultKafkaConsumerFactory<Integer, Collection<ConsumerRecord<Integer, String>>> cf =
				new DefaultKafkaConsumerFactory<>(consumerProps);
		KafkaMessageListenerContainer<Integer, Collection<ConsumerRecord<Integer, String>>> container =
				new KafkaMessageListenerContainer<>(cf, containerProperties);
		container.setBeanName(this.testName);
		AggregatingReplyingKafkaTemplate<Integer, String, String> template =
				new AggregatingReplyingKafkaTemplate<>(this.config.pf(), container,
						(list, timeout) -> {
							releaseCount.incrementAndGet();
							return list.size() == releaseSize || timeout;
						});
		template.setSharedReplyTopic(true);
		template.start();
		assertThat(template.getAssignedReplyTopicPartitions()).hasSize(1);
		assertThat(template.getAssignedReplyTopicPartitions().iterator().next().topic()).isEqualTo(topic.getTopic());
		return template;
	}

	@Test
	public void withCustomHeaders() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(new TopicPartitionOffset(G_REPLY, 1));
		template.setCorrelationHeaderName("custom.correlation.id");
		template.setReplyTopicHeaderName("custom.reply.to");
		template.setReplyPartitionHeaderName("custom.reply.partition");
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			ProducerRecord<Integer, String> record = new ProducerRecord<>(G_REQUEST, null, null, null, "foo", headers);
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("fooWithCustomHeaders");
			assertThat(consumerRecord.partition()).isEqualTo(1);
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void nullDuration() throws Exception {
		ProducerFactory pf = mock(ProducerFactory.class);
		Producer producer = mock(Producer.class);
		willAnswer(invocation -> {
			Callback callback = invocation.getArgument(1);
			CompletableFuture<Object> future = new CompletableFuture<>();
			future.complete("done");
			callback.onCompletion(new RecordMetadata(new TopicPartition("foo", 0), 0L, 0, 0L, 0, 0), null);
			return future;
		}).given(producer).send(any(), any());
		given(pf.createProducer()).willReturn(producer);
		GenericMessageListenerContainer container = mock(GenericMessageListenerContainer.class);
		ContainerProperties properties = new ContainerProperties("two");
		given(container.getContainerProperties()).willReturn(properties);
		ReplyingKafkaTemplate template = new ReplyingKafkaTemplate(pf, container);
		template.start();
		Message<?> msg = MessageBuilder.withPayload("foo".getBytes())
				.setHeader(KafkaHeaders.TOPIC, "foo")
				.build();
		// was NPE here
		template.sendAndReceive(new ProducerRecord("foo", 0, "bar", "baz"), null).getSendFuture().get();
	}

	@SuppressWarnings("unchecked")
	@Test
	void replyFutureCompletesExceptionallyWhenSendFails() throws Exception {
		ProducerFactory<Integer, String> pf = mock();
		Producer<Integer, String> producer = mock();
		RuntimeException sendFailure = new RuntimeException("send failed");
		willAnswer(invocation -> {
			Callback callback = invocation.getArgument(1);
			callback.onCompletion(null, sendFailure);
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		given(pf.createProducer()).willReturn(producer);
		GenericMessageListenerContainer<Integer, String> container = mock();
		ContainerProperties properties = new ContainerProperties("replies");
		given(container.getContainerProperties()).willReturn(properties);
		ReplyingKafkaTemplate<Integer, String, String> template = new ReplyingKafkaTemplate<>(pf, container);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.start();
		try {
			RequestReplyFuture<Integer, String, String> future =
					template.sendAndReceive(new ProducerRecord<>("requests", 0, 1, "request"));
			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> future.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(KafkaProducerException.class)
					.satisfies(ex -> assertThat(ex.getCause().getCause()).isSameAs(sendFailure));
			assertThat(KafkaTestUtils.getPropertyValue(template, "futures", Map.class)).isEmpty();
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void setDefaultReplyTimeoutRejectsNegativeNamingItsOwnProperty() {
		ProducerFactory pf = mock(ProducerFactory.class);
		GenericMessageListenerContainer container = mock(GenericMessageListenerContainer.class);
		given(container.getContainerProperties()).willReturn(new ContainerProperties("two"));
		ReplyingKafkaTemplate template = new ReplyingKafkaTemplate(pf, container);

		assertThatIllegalArgumentException()
				.isThrownBy(() -> template.setDefaultReplyTimeout(Duration.ofMillis(-1)))
				.withMessage("'defaultReplyTimeout' must be >= 0");
	}

	@SuppressWarnings({ "rawtypes", "unchecked" })
	@Test
	void requestTimeoutWithMessage() throws Exception {
		ProducerFactory pf = mock(ProducerFactory.class);
		Producer producer = mock(Producer.class);
		willAnswer(invocation -> {
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		given(pf.createProducer()).willReturn(producer);
		GenericMessageListenerContainer container = mock(GenericMessageListenerContainer.class);
		ContainerProperties properties = new ContainerProperties("two");
		given(container.getContainerProperties()).willReturn(properties);
		ReplyingKafkaTemplate template = new ReplyingKafkaTemplate(pf, container);
		template.start();
		Message<?> msg = MessageBuilder.withPayload("foo".getBytes())
				.setHeader(KafkaHeaders.TOPIC, "foo")
				.build();
		long t1 = System.currentTimeMillis();
		CompletableFuture future = template.sendAndReceive(msg, Duration.ofMillis(10),
				new ParameterizedTypeReference<Foo>() {
				});
		assertThatExceptionOfType(ExecutionException.class).isThrownBy(() -> future.get(10, TimeUnit.SECONDS));
		assertThat(System.currentTimeMillis() - t1).isLessThan(3000L);
	}

	@Test
	void testMessageIterableReturn() throws Exception {
		ReplyingKafkaTemplate<Integer, String, String> template = createTemplate(M_REPLY);
		try {
			template.setDefaultReplyTimeout(Duration.ofSeconds(30));
			Headers headers = new RecordHeaders();
			ProducerRecord<Integer, String> record = new ProducerRecord<>(M_REQUEST, null, null, null, "foo", headers);
			RequestReplyFuture<Integer, String, String> future = template.sendAndReceive(record);
			future.getSendFuture().get(10, TimeUnit.SECONDS); // send ok
			ConsumerRecord<Integer, String> consumerRecord = future.get(30, TimeUnit.SECONDS);
			assertThat(consumerRecord.value()).isEqualTo("FOO");
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Test
	public void replyTopicAndReplyPartitionCanBeNullDuringInitialization() {

		ProducerFactory<Integer, String> pf = mock();
		GenericMessageListenerContainer<Integer, String> container = mock();
		given(container.getContainerProperties()).willReturn(new ContainerProperties((Pattern) null));
		ReplyingKafkaTemplate<Integer, String, String> template = new ReplyingKafkaTemplate<>(pf, container);

		assertThat(ReflectionTestUtils.getField(template, ReplyingKafkaTemplate.class, "replyTopic")).isNull();
		assertThat(ReflectionTestUtils.getField(template, ReplyingKafkaTemplate.class, "replyPartition")).isNull();
	}

	@SuppressWarnings("unchecked")
	@Test
	void pendingReplyFuturesCompleteExceptionallyOnStop() throws Exception {
		ProducerFactory<Integer, String> pf = mock();
		Producer<Integer, String> producer = mock();
		given(producer.send(any(), any())).willReturn(new CompletableFuture<>());
		given(pf.createProducer()).willReturn(producer);
		GenericMessageListenerContainer<Integer, String> container = mock();
		given(container.getContainerProperties()).willReturn(new ContainerProperties("replies"));
		ReplyingKafkaTemplate<Integer, String, String> template = new ReplyingKafkaTemplate<>(pf, container);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.start();
		try {
			RequestReplyFuture<Integer, String, String> recordFuture =
					template.sendAndReceive(new ProducerRecord<>("requests", 0, 1, "request"));
			Message<?> message = MessageBuilder.withPayload("request")
					.setHeader(KafkaHeaders.TOPIC, "requests")
					.build();
			RequestReplyTypedMessageFuture<Integer, String, String> messageFuture =
					template.sendAndReceive(message, new ParameterizedTypeReference<String>() {
					});
			template.stop();

			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> recordFuture.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(KafkaException.class);
			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> messageFuture.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(KafkaException.class);
			assertThat(KafkaTestUtils.getPropertyValue(template, "futures", Map.class)).isEmpty();
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@SuppressWarnings("unchecked")
	@Test
	void aggregatingTemplateClearsPendingAndCommitsAfterStopAndRestart() throws Exception {
		GenericMessageListenerContainer<Integer, Collection<ConsumerRecord<Integer, String>>> container = mock();
		ContainerProperties properties = new ContainerProperties("replies");
		properties.setAckMode(AckMode.MANUAL);
		given(container.getContainerProperties()).willReturn(properties);
		ProducerFactory<Integer, String> pf = mock();
		Producer<Integer, String> producer = mock();
		given(pf.createProducer()).willReturn(producer);
		List<byte[]> correlations = new ArrayList<>();
		willAnswer(invocation -> {
			ProducerRecord<Integer, String> rec = invocation.getArgument(0);
			correlations.add(rec.headers().lastHeader(KafkaHeaders.CORRELATION_ID).value());
			return new CompletableFuture<>();
		}).given(producer).send(any(), any());
		AggregatingReplyingKafkaTemplate<Integer, String, String> template = new AggregatingReplyingKafkaTemplate<>(
				pf, container, (list, timeout) -> list.size() == 2);
		template.setDefaultReplyTimeout(Duration.ofSeconds(30));
		template.start();
		try {
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> pendingFuture1 =
					template.sendAndReceive(new ProducerRecord<>("requests", null, "req1"));
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> completedFuture =
					template.sendAndReceive(new ProducerRecord<>("requests", null, "req2"));

			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> partialForReq1 =
					new ConsumerRecord<>("replies", 0, 0L, null, Collections.emptyList());
			partialForReq1.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlations.get(0)));
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> completeForReq2a =
					new ConsumerRecord<>("replies", 0, 1L, null, Collections.emptyList());
			completeForReq2a.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlations.get(1)));
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> completeForReq2b =
					new ConsumerRecord<>("replies", 0, 2L, null, Collections.emptyList());
			completeForReq2b.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlations.get(1)));

			Consumer<?, ?> consumer = mock();
			template.onMessage(List.of(partialForReq1, completeForReq2a, completeForReq2b), consumer);
			assertThat(completedFuture.get(10, TimeUnit.SECONDS)).isNotNull();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).hasSize(1);
			assertThat(KafkaTestUtils.getPropertyValue(template, "offsets", Map.class)).hasSize(1);

			template.stop();
			assertThatExceptionOfType(ExecutionException.class)
					.isThrownBy(() -> pendingFuture1.get(10, TimeUnit.SECONDS))
					.withCauseInstanceOf(KafkaException.class);
			assertThat(KafkaTestUtils.getPropertyValue(template, "futures", Map.class)).isEmpty();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).isEmpty();
			assertThat(KafkaTestUtils.getPropertyValue(template, "offsets", Map.class)).isEmpty();

			template.start();
			RequestReplyFuture<Integer, String, Collection<ConsumerRecord<Integer, String>>> restartedFuture =
					template.sendAndReceive(new ProducerRecord<>("requests", null, "req3"));
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> reply3a =
					new ConsumerRecord<>("replies", 1, 5L, null, Collections.emptyList());
			reply3a.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlations.get(2)));
			ConsumerRecord<Integer, Collection<ConsumerRecord<Integer, String>>> reply3b =
					new ConsumerRecord<>("replies", 1, 6L, null, Collections.emptyList());
			reply3b.headers().add(new RecordHeader(KafkaHeaders.CORRELATION_ID, correlations.get(2)));

			Consumer<?, ?> restartedConsumer = mock();
			template.onMessage(List.of(reply3a, reply3b), restartedConsumer);
			assertThat(restartedFuture.get(10, TimeUnit.SECONDS)).isNotNull();
			assertThat(KafkaTestUtils.getPropertyValue(template, "pending", Map.class)).isEmpty();
			verify(restartedConsumer).commitSync(
					Map.of(new TopicPartition("replies", 1), new OffsetAndMetadata(7L)),
					Duration.ofSeconds(30));
		}
		finally {
			template.stop();
			template.destroy();
		}
	}

	@Configuration
	@EnableKafka
	public static class Config {

		@Autowired
		private EmbeddedKafkaBroker embeddedKafka;

		@Bean
		public DefaultKafkaProducerFactory<Integer, String> pf() {
			Map<String, Object> producerProps = KafkaTestUtils.producerProps(this.embeddedKafka);
			producerProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000L);
			return new DefaultKafkaProducerFactory<>(producerProps);
		}

		@Bean
		public DefaultKafkaConsumerFactory<Integer, String> cf() {
			Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(this.embeddedKafka, "serverSide", false);
			return new DefaultKafkaConsumerFactory<>(consumerProps);
		}

		@Bean
		public KafkaTemplate<Integer, String> template() {
			return new KafkaTemplate<>(pf());
		}

		@Bean
		public ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory() {
			ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(cf());
			factory.setReplyTemplate(template());
			factory.setReplyHeadersConfigurer((k, v) -> k.equals("baz"));
			factory.setMissingTopicsFatal(false);
			return factory;
		}

		@Bean
		public ConcurrentKafkaListenerContainerFactory<Integer, String> customListenerContainerFactory() {
			ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(cf());
			factory.setReplyTemplate(template());
			factory.setCorrelationHeaderName("customCorrelation");
			factory.setMissingTopicsFatal(false);
			return factory;
		}

		@Bean
		public ConcurrentKafkaListenerContainerFactory<Integer, String> simpleMapperFactory() {
			ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
					new ConcurrentKafkaListenerContainerFactory<>();
			factory.setConsumerFactory(cf());
			factory.setReplyTemplate(template());
			MessagingMessageConverter messageConverter = new MessagingMessageConverter();
			messageConverter.setHeaderMapper(new SimpleKafkaHeaderMapper());
			factory.setRecordMessageConverter(messageConverter);
			factory.setReplyHeadersConfigurer(new ReplyHeadersConfigurer() {

				@Override
				public boolean shouldCopy(String headerName, Object headerValue) {
					return false;
				}

				@Override
				public Map<String, Object> additionalHeaders() {
					return Collections.singletonMap("qux", "fiz");
				}

			});
			return factory;
		}

		@KafkaListener(id = A_REQUEST, topics = A_REQUEST)
		@SendTo  // default REPLY_TOPIC header
		public String handleA(String in) throws InterruptedException {
			if (in.equals("slow")) {
				Thread.sleep(50);
			}
			if (in.equals("\"getAFoo\"")) {
				return ("{\"bar\":\"baz\"}");
			}
			if (in.equals("\"getFoos\"")) {
				return ("[{\"bar\":\"baz\"},{\"bar\":\"qux\"}]");
			}
			return in.toUpperCase();
		}

		@KafkaListener(topics = B_REQUEST, containerFactory = "simpleMapperFactory")
		@SendTo  // default REPLY_TOPIC header
		public String handleB(String in) {
			return in.substring(0, 1) + in.substring(1).toUpperCase();
		}

		@Bean
		public MultiMessageReturn mmr() {
			return new MultiMessageReturn();
		}

		@Bean
		public HandlerReturn handlerReturn() {
			return new HandlerReturn();
		}

		@KafkaListener(id = "def1", topics = { D_REQUEST, E_REQUEST, F_REQUEST },
				containerFactory = "customListenerContainerFactory")
		@SendTo  // default REPLY_TOPIC header
		public Message<String> dListener1(String in, @Header("customCorrelation") byte[] correlation) {
			return MessageBuilder.withPayload(in.toUpperCase())
					.setHeader("customCorrelation", correlation)
					.build();
		}

		@KafkaListener(id = "def2", topics = { D_REQUEST, E_REQUEST, F_REQUEST },
				containerFactory = "customListenerContainerFactory")
		@SendTo  // default REPLY_TOPIC header
		public Message<String> dListener2(String in) {
			return MessageBuilder.withPayload(in.substring(0, 1) + in.substring(1).toUpperCase())
					.build();
		}

		@KafkaListener(id = "def3", topics = { D_REQUEST, E_REQUEST, F_REQUEST },
				containerFactory = "customListenerContainerFactory")
		@SendTo  // default REPLY_TOPIC header
		public String dListener3(String in) {
			return in.substring(0, 1).toUpperCase() + in.substring(1);
		}

		@KafkaListener(id = G_REQUEST, topics = G_REQUEST)
		public void gListener(Message<String> in) {
			String replyTopic = new String(in.getHeaders().get("custom.reply.to", byte[].class));
			int replyPart = ByteBuffer.wrap(in.getHeaders().get("custom.reply.partition", byte[].class)).getInt();
			ProducerRecord<Integer, String> record = new ProducerRecord<>(replyTopic, replyPart, null,
					in.getPayload() + "WithCustomHeaders");
			record.headers().add(new RecordHeader("custom.correlation.id",
					in.getHeaders().get("custom.correlation.id", byte[].class)));
			template().send(record);
		}

		@KafkaListener(id = H_REQUEST, topics = H_REQUEST)
		@SendTo  // default REPLY_TOPIC header
		public Message<?> messageReturn(String in) {
			return MessageBuilder.withPayload(in.toUpperCase())
					.setHeader(KafkaHeaders.KEY, 42)
					.build();
		}

		@KafkaListener(id = J_REQUEST, topics = J_REQUEST)
		@SendTo  // default REPLY_TOPIC header
		public String handleJ(String in) throws InterruptedException {
			return in.toUpperCase();
		}

		@KafkaListener(id = K_REQUEST, topics = { K_REQUEST })
		@SendTo
		public String handleK(ConsumerRecord<String, String> in) {
			return in.value().toUpperCase();
		}

		@KafkaListener(id = L_REQUEST, topics = L_REQUEST)
		@SendTo  // default REPLY_TOPIC header
		public Message<String> handleL(String in) throws InterruptedException {
			return MessageBuilder.withPayload(in.toUpperCase())
					.setHeader("serverSentAnError", "user error")
					.build();
		}

		@KafkaListener(id = M_REQUEST, topics = M_REQUEST)
		@SendTo  // default REPLY_TOPIC header
		public List<Message<String>> handleM(String in) throws InterruptedException {
			Message<String> message = MessageBuilder.withPayload(in.toUpperCase())
					.setHeader("serverSentAnError", "user error")
					.build();
			return Collections.singletonList(message);
		}

		@KafkaListener(id = CUSTOM_REPLY_HEADER_REQUEST, topics = CUSTOM_REPLY_HEADER_REQUEST)
		@SendTo(CUSTOM_REPLY_HEADER_REPLY)
		public Message<String> handleCustomReplyHeaderNoReplyPartition(ConsumerRecord<?, String> inputMessage) {
			return MessageBuilder.withPayload("OK")
					.setHeader("originalPayload", inputMessage.value())
					.build();
		}

		@KafkaListener(id = CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST, topics = CUSTOM_REPLY_HEADER_WITH_PARTITION_REQUEST)
		@SendTo(CUSTOM_REPLY_HEADER_WITH_PARTITION_REPLY)
		public Message<String> handleCustomReplyHeaderDefaultPartitionHeader(ConsumerRecord<?, String> inputMessage) {
			return MessageBuilder.withPayload("OK")
					.setHeader("originalPayload", inputMessage.value())
					.build();
		}
	}

	@KafkaListener(topics = C_REQUEST, groupId = C_REQUEST)
	@SendTo
	public static class MultiMessageReturn {

		@KafkaHandler
		public Message<?> listen1(String in, @Header(KafkaHeaders.REPLY_TOPIC) byte[] replyTo,
				@Header(KafkaHeaders.CORRELATION_ID) byte[] correlation) {

			return MessageBuilder.withPayload(in.toUpperCase())
					.setHeader(KafkaHeaders.TOPIC, replyTo)
					.setHeader(KafkaHeaders.KEY, 42)
					.setHeader(KafkaHeaders.CORRELATION_ID, correlation)
					.build();
		}

	}

	@KafkaListener(topics = I_REQUEST, groupId = I_REQUEST)
	public static class HandlerReturn {

		@KafkaHandler
		@SendTo
		public String listen1(String in) {
			return in.toUpperCase();
		}

	}

	public static class BadDeser implements Deserializer<Object> {

		@Override
		public Object deserialize(String topic, byte[] data) {
			return null;
		}

		@Override
		public Object deserialize(String topic, Headers headers, byte[] data) {
			throw new IllegalStateException("test reply deserialization failure");
		}

	}

	public static class Foo {

		private String bar;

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

}
