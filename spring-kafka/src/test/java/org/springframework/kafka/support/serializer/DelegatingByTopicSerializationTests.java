/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.BytesDeserializer;
import org.apache.kafka.common.serialization.BytesSerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.DoubleSerializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.ShortSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * @author Gary Russell
 * @author Wang Zhiyang
 * @author Rene Choi
 * @author Ngoc Nhan
 * @author sjack z
 * @author Kanaiya Thacker
 *
 * @since 2.8
 *
 */
public class DelegatingByTopicSerializationTests {

	@Test
	void configureSerializerAfterRemovingDelegate() {
		Pattern pattern = Pattern.compile("orders");
		IntegerSerializer original = new IntegerSerializer();
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer(
				Map.of(pattern, original), new ByteArraySerializer());

		assertThat(serializer.removeDelegate(pattern)).isSameAs(original);
		serializer.configure(Map.of(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG,
				"orders:" + StringSerializer.class.getName()), false);
		assertThat(serializer.serialize("orders", "order")).isEqualTo("order".getBytes(StandardCharsets.UTF_8));
	}

	@Test
	void retainDuplicateCheckWhileAnotherDelegateUsesThePattern() {
		Pattern pattern = Pattern.compile("orders");
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer(
				Map.of(pattern, new IntegerSerializer()), new ByteArraySerializer());
		serializer.addDelegate(Pattern.compile("orders"), new StringSerializer());
		serializer.removeDelegate(pattern);

		IntegerSerializer duplicate = spy(new IntegerSerializer());
		serializer.configure(Map.of(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG,
				Map.of("orders", duplicate)), false);
		verifyNoInteractions(duplicate);
	}

	@Test
	void configureDeserializerAfterRemovingDelegate() {
		Pattern pattern = Pattern.compile("orders");
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer(
				Map.of(pattern, new IntegerDeserializer()), new ByteArrayDeserializer());

		deserializer.removeDelegate(pattern);
		deserializer.configure(Map.of(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_CONFIG,
				Map.of("orders", new StringDeserializer())), false);
		assertThat(deserializer.deserialize("orders", "order".getBytes(StandardCharsets.UTF_8))).isEqualTo("order");
	}

	@Test
	void testWithMapConfig() {
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		Map<String, Object> configs = new HashMap<>();
		Map<String, Object> serializers = new HashMap<>();
		serializers.put("fo.*", new BytesSerializer());
		serializers.put("bar", IntegerSerializer.class);
		serializers.put("baz", StringSerializer.class);
		configs.put(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG, serializers);
		configs.put(DelegatingByTopicSerializer.CASE_SENSITIVE, "false");
		configs.put(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_DEFAULT, ByteArraySerializer.class);
		serializer.configure(configs, false);
		assertThatSerializer(serializer);
		assertThat(serializer.findDelegate("Foo")).isInstanceOf(BytesSerializer.class);
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer();
		Map<String, Object> deserializers = new HashMap<>();
		deserializers.put("fo.*", new BytesDeserializer());
		deserializers.put("bar", IntegerDeserializer.class);
		deserializers.put("baz", StringDeserializer.class);
		configs.put(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_CONFIG, deserializers);
		configs.put(DelegatingByTopicDeserializer.CASE_SENSITIVE, false);
		configs.put(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_DEFAULT, ByteArrayDeserializer.class);
		deserializer.configure(configs, false);
		assertThatDeserializer(deserializer);
		assertThat(deserializer.findDelegate("Foo")).isInstanceOf(BytesDeserializer.class);
		byte[] serialized = serializer.serialize("baz", "qux");
		assertThat(deserializer.deserialize("baz", null, serialized)).isEqualTo("qux");
		assertThat(deserializer.deserialize("baz", null, ByteBuffer.wrap(serialized))).isEqualTo("qux");
	}

	@Test
	void deserializeWithoutHeaders() {
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer();
		Map<String, Object> configs = new HashMap<>();
		configs.put(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_CONFIG,
				"baz:" + StringDeserializer.class.getName());
		configs.put(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_DEFAULT, ByteArrayDeserializer.class);
		deserializer.configure(configs, false);

		byte[] serialized = "qux".getBytes(StandardCharsets.UTF_8);
		assertThat(deserializer.deserialize("baz", serialized)).isEqualTo("qux");
		byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
		assertThat(deserializer.deserialize("unmatched-topic", payload)).isEqualTo(payload);
		assertThat(deserializer.deserialize("baz", null)).isNull();

		ErrorHandlingDeserializer<Object> ehd = new ErrorHandlingDeserializer<>(deserializer);
		assertThat(ehd.deserialize("baz", serialized)).isEqualTo("qux");
	}

	@Test
	void testWithPropertyConfig() {
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		Map<String, Object> configs = new HashMap<>();
		configs.put(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG, "fo*:" + BytesSerializer.class.getName()
				+ ", bar:" + IntegerSerializer.class.getName() + ", baz: " + StringSerializer.class.getName());
		configs.put(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_DEFAULT, ByteArraySerializer.class);
		serializer.configure(configs, false);
		assertThatSerializer(serializer);
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer();
		configs.put(DelegatingByTopicDeserializer.VALUE_SERIALIZATION_TOPIC_CONFIG, "fo*:" + BytesDeserializer.class.getName()
				+ ", bar:" + IntegerDeserializer.class.getName() + ", baz: " + StringDeserializer.class.getName());
		configs.put(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_DEFAULT, ByteArrayDeserializer.class);
		deserializer.configure(configs, false);
		assertThatDeserializer(deserializer);
	}

	@Test
	void testWithMapConfigKeys() {
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		Map<String, Object> configs = new HashMap<>();
		Map<String, Object> serializers = new HashMap<>();
		serializers.put("fo.*", new BytesSerializer());
		serializers.put("bar", IntegerSerializer.class);
		serializers.put("baz", StringSerializer.class);
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_CONFIG, serializers);
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_DEFAULT, ByteArraySerializer.class);
		serializer.configure(configs, true);
		assertThatSerializer(serializer);
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer();
		Map<String, Object> deserializers = new HashMap<>();
		deserializers.put("fo.*", new BytesDeserializer());
		deserializers.put("bar", IntegerDeserializer.class);
		deserializers.put("baz", StringDeserializer.class);
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_CONFIG, deserializers);
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_DEFAULT, ByteArrayDeserializer.class);
		deserializer.configure(configs, true);
		assertThatDeserializer(deserializer);
		byte[] serialized = serializer.serialize("baz", "qux");
		assertThat(deserializer.deserialize("baz", null, serialized)).isEqualTo("qux");
		assertThat(deserializer.deserialize("baz", null, ByteBuffer.wrap(serialized))).isEqualTo("qux");
	}

	@Test
	void testWithPropertyConfigKeys() {
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		Map<String, Object> configs = new HashMap<>();
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_CONFIG, "fo*:" + BytesSerializer.class.getName()
				+ ", bar:" + IntegerSerializer.class.getName() + ", baz: " + StringSerializer.class.getName());
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_DEFAULT, ByteArraySerializer.class);
		serializer.configure(configs, true);
		assertThatSerializer(serializer);
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer();
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_CONFIG, "fo*:" + BytesDeserializer.class.getName()
				+ ", bar:" + IntegerDeserializer.class.getName() + ", baz: " + StringDeserializer.class.getName());
		configs.put(DelegatingByTopicSerializer.KEY_SERIALIZATION_TOPIC_DEFAULT, ByteArrayDeserializer.class);
		deserializer.configure(configs, true);
		assertThatDeserializer(deserializer);
	}

	@Test
	void closeClosesDefaultSerializerDelegate() {
		Serializer<?> patternDelegate = spy(new StringSerializer());
		Serializer<?> defaultDelegate = spy(new ByteArraySerializer());
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer(
				Map.of(Pattern.compile("foo"), patternDelegate), defaultDelegate);

		serializer.close();

		verify(patternDelegate).close();
		verify(defaultDelegate).close();
	}

	@Test
	void closeClosesDefaultDeserializerDelegate() {
		Deserializer<?> patternDelegate = spy(new StringDeserializer());
		Deserializer<?> defaultDelegate = spy(new ByteArrayDeserializer());
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer(
				Map.of(Pattern.compile("foo"), patternDelegate), defaultDelegate);

		deserializer.close();

		verify(patternDelegate).close();
		verify(defaultDelegate).close();
	}

	@Test
	void serializeWithNullDataOrHeaders() {

		try (DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer()) {

			assertThat(serializer.serialize("topic", null)).isNull();
			assertThat(serializer.serialize("topic", new RecordHeaders(), null)).isNull();
		}
	}

	@Test
	void configureConfiguresDefaultSerializerDelegate() {
		Serializer<?> patternDelegate = spy(new StringSerializer());
		Serializer<?> defaultDelegate = spy(new StringSerializer());
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer(
				Map.of(Pattern.compile("foo"), patternDelegate), defaultDelegate);
		Map<String, Object> configs = Map.of("value.serializer.encoding", "UTF-16");

		serializer.configure(configs, false);

		verify(patternDelegate).configure(configs, false);
		verify(defaultDelegate).configure(configs, false);
		assertThat(serializer.serialize("other", "abc")).isEqualTo("abc".getBytes(StandardCharsets.UTF_16));
	}

	@Test
	void configureConfiguresDefaultDeserializerDelegate() {
		Deserializer<?> patternDelegate = spy(new StringDeserializer());
		Deserializer<?> defaultDelegate = spy(new StringDeserializer());
		DelegatingByTopicDeserializer deserializer = new DelegatingByTopicDeserializer(
				Map.of(Pattern.compile("foo"), patternDelegate), defaultDelegate);
		Map<String, Object> configs = Map.of("value.deserializer.encoding", "UTF-16");

		deserializer.configure(configs, false);

		verify(patternDelegate).configure(configs, false);
		verify(defaultDelegate).configure(configs, false);
		assertThat(deserializer.deserialize("other", null, "abc".getBytes(StandardCharsets.UTF_16))).isEqualTo("abc");
	}

	@Test
	void overlappingPatternsAreMatchedInConstructorMapOrder() {
		Map<Pattern, Serializer<?>> delegates = new LinkedHashMap<>();
		delegates.put(Pattern.compile("topic1"), new BytesSerializer());
		delegates.put(Pattern.compile("topic.*"), new IntegerSerializer());
		delegates.put(Pattern.compile("top.*"), new LongSerializer());
		delegates.put(Pattern.compile("to.*"), new ShortSerializer());
		delegates.put(Pattern.compile("t.*"), new DoubleSerializer());
		delegates.put(Pattern.compile(".*"), new StringSerializer());
		assertThatPatternsAreMatchedInOrder(new DelegatingByTopicSerializer(delegates, new ByteArraySerializer()));
	}

	@Test
	void overlappingPatternsAreMatchedInMapConfigOrder() {
		Map<String, Object> delegates = new LinkedHashMap<>();
		delegates.put("topic1", new BytesSerializer());
		delegates.put("topic.*", IntegerSerializer.class);
		delegates.put("top.*", LongSerializer.class.getName());
		delegates.put("to.*", new ShortSerializer());
		delegates.put("t.*", DoubleSerializer.class);
		delegates.put(".*", StringSerializer.class.getName());
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		serializer.configure(Map.of(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG, delegates), false);
		assertThatPatternsAreMatchedInOrder(serializer);
	}

	@Test
	void overlappingPatternsAreMatchedInPropertyConfigOrder() {
		DelegatingByTopicSerializer serializer = new DelegatingByTopicSerializer();
		serializer.configure(Map.of(DelegatingByTopicSerializer.VALUE_SERIALIZATION_TOPIC_CONFIG,
				"topic1:" + BytesSerializer.class.getName()
						+ ", topic.*:" + IntegerSerializer.class.getName()
						+ ", top.*:" + LongSerializer.class.getName()
						+ ", to.*:" + ShortSerializer.class.getName()
						+ ", t.*:" + DoubleSerializer.class.getName()
						+ ", .*:" + StringSerializer.class.getName()), false);
		assertThatPatternsAreMatchedInOrder(serializer);
	}

	private void assertThatPatternsAreMatchedInOrder(DelegatingByTopicSerializer serializer) {
		assertThat(serializer.findDelegate("topic1")).isInstanceOf(BytesSerializer.class);
		assertThat(serializer.findDelegate("topic2")).isInstanceOf(IntegerSerializer.class);
		assertThat(serializer.findDelegate("top")).isInstanceOf(LongSerializer.class);
		assertThat(serializer.findDelegate("to")).isInstanceOf(ShortSerializer.class);
		assertThat(serializer.findDelegate("t")).isInstanceOf(DoubleSerializer.class);
		assertThat(serializer.findDelegate("other")).isInstanceOf(StringSerializer.class);
	}

	private void assertThatSerializer(DelegatingByTopicSerializer serializer) {
		assertThat(serializer.findDelegate("foo")).isInstanceOf(BytesSerializer.class);
		assertThat(serializer.findDelegate("bar")).isInstanceOf(IntegerSerializer.class);
		assertThat(serializer.findDelegate("baz")).isInstanceOf(StringSerializer.class);
		assertThat(serializer.findDelegate("defaultTopic")).isInstanceOf(ByteArraySerializer.class);
	}

	private void assertThatDeserializer(DelegatingByTopicDeserializer deserializer) {
		assertThat(deserializer.findDelegate("foo")).isInstanceOf(BytesDeserializer.class);
		assertThat(deserializer.findDelegate("bar")).isInstanceOf(IntegerDeserializer.class);
		assertThat(deserializer.findDelegate("baz")).isInstanceOf(StringDeserializer.class);
		assertThat(deserializer.findDelegate("defaultTopic")).isInstanceOf(ByteArrayDeserializer.class);
	}

	@Test
	void delegatesCanBeAddedAndRemovedConcurrently() throws Exception {
		DelegatingByTopicSerializer serializer =
				new DelegatingByTopicSerializer(new LinkedHashMap<>(), new ByteArraySerializer());
		for (int i = 0; i < 200; i++) {
			serializer.addDelegate(Pattern.compile("base" + i), new StringSerializer());
		}
		java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(2);
		java.util.List<java.util.concurrent.Future<?>> tasks = new java.util.ArrayList<>();
		for (String prefix : java.util.List.of("one", "two")) {
			tasks.add(executor.submit(() -> {
				for (int i = 0; i < 20000; i++) {
					Pattern pattern = Pattern.compile(prefix + i);
					serializer.addDelegate(pattern, new StringSerializer());
					serializer.removeDelegate(pattern);
				}
			}));
		}
		for (java.util.concurrent.Future<?> task : tasks) {
			task.get();
		}
		executor.shutdown();
	}

}
