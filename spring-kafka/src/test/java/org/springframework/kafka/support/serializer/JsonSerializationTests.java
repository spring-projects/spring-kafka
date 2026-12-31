/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.core.exc.StreamReadException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.type.TypeFactory;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.kafka.support.mapping.DefaultJacksonJavaTypeMapper;
import org.springframework.kafka.support.mapping.JacksonJavaTypeMapper;
import org.springframework.kafka.support.serializer.testentities.DummyEntity;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * @author Igor Stepanov
 * @author Artem Bilan
 * @author Yanming Zhou
 * @author Torsten Schleede
 * @author Gary Russell
 * @author Ivan Ponomarev
 * @author Soby Chacko
 * @author Ngoc Nhan
 * @author Hyunseung LIM
 */
public class JsonSerializationTests {

	private StringSerializer stringWriter;

	private StringDeserializer stringReader;

	private JacksonJsonSerializer<Object> jsonWriter;

	private JacksonJsonDeserializer<DummyEntity> jsonReader;

	private JacksonJsonDeserializer<DummyEntity[]> jsonArrayReader;

	private JacksonJsonDeserializer<DummyEntity> dummyEntityJsonDeserializer;

	private JacksonJsonDeserializer<DummyEntity[]> dummyEntityArrayJsonDeserializer;

	private DummyEntity entity;

	private DummyEntity[] entityArray;

	private String topic;

	@BeforeEach
	void init() {
		entity = new DummyEntity();
		entity.intValue = 19;
		entity.longValue = 7L;
		entity.stringValue = "dummy";
		List<String> list = Arrays.asList("dummy1", "dummy2");
		entity.complexStruct = new HashMap<>();
		entity.complexStruct.put((short) 4, list);
		entityArray = new DummyEntity[] { entity };

		topic = "topic-name";

		jsonReader = new JacksonJsonDeserializer<DummyEntity>() { };
		jsonReader.close(); // does nothing, so may be called any time, or not called at all
		jsonArrayReader = new JacksonJsonDeserializer<DummyEntity[]>() { };
		jsonArrayReader.configure(new HashMap<>(), false);
		jsonArrayReader.close(); // does nothing, so may be called any time, or not called at all
		jsonWriter = new JacksonJsonSerializer<>();
		jsonWriter.close(); // does nothing, so may be called any time, or not called at all
		stringReader = new StringDeserializer();
		stringReader.configure(new HashMap<>(), false);
		stringWriter = new StringSerializer();
		stringWriter.configure(new HashMap<>(), false);
		dummyEntityJsonDeserializer = new DummyEntityJsonDeserializer();
		dummyEntityArrayJsonDeserializer = new DummyEntityArrayJsonDeserializer();
	}

	/*
	 * 1. Serialize test entity to byte array.
	 * 2. Deserialize it back from the created byte array.
	 * 3. Check the result with the source entity.
	 */
	@Test
	void testDeserializeSerializedEntityEquals() {
		assertThat(jsonReader.deserialize(topic, jsonWriter.serialize(topic, entity))).isEqualTo(entity);
		Headers headers = new RecordHeaders();
		headers.add(DefaultJacksonJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, DummyEntity.class.getName().getBytes());
		assertThat(dummyEntityJsonDeserializer.deserialize(topic, headers, jsonWriter.serialize(topic, entity))).isEqualTo(entity);
	}

	/*
	 * 1. Serialize test entity array to byte array.
	 * 2. Deserialize it back from the created byte array.
	 * 3. Check the result with the source entity array.
	 */
	@Test
	void testDeserializeSerializedEntityArrayEquals() {
		assertThat(jsonArrayReader.deserialize(topic, jsonWriter.serialize(topic, entityArray))).isEqualTo(entityArray);
		Headers headers = new RecordHeaders();
		headers.add(DefaultJacksonJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, DummyEntity[].class.getName().getBytes());
		assertThat(dummyEntityArrayJsonDeserializer.deserialize(topic, headers, jsonWriter.serialize(topic, entityArray))).isEqualTo(entityArray);
	}

	/*
	 * 1. Serialize "dummy" String to byte array.
	 * 2. Deserialize it back from the created byte array.
	 * 3. Fails with SerializationException.
	 */
	@Test
	void testDeserializeSerializedDummyException() {
		assertThatExceptionOfType(SerializationException.class)
				.isThrownBy(() -> jsonReader.deserialize(topic, stringWriter.serialize(topic, "dummy")))
				.withMessageStartingWith("Can't deserialize data [")
				.withCauseInstanceOf(StreamReadException.class);

		Headers headers = new RecordHeaders();
		headers.add(DefaultJacksonJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME, "com.malware.DummyEntity".getBytes());
		assertThatIllegalArgumentException()
				.isThrownBy(() -> dummyEntityJsonDeserializer
						.deserialize(topic, headers, jsonWriter.serialize(topic, entity)))
				.withMessageContaining("not in the trusted packages")
				.withMessageContaining("spring.json.trusted.packages")
				.withMessageContaining("addTrustedPackages")
				.withMessageNotContaining("trust all (*)");
	}

	@Test
	void testSerializedStringNullEqualsNull() {
		assertThat(stringWriter.serialize(topic, null)).isEqualTo(null);
	}

	@Test
	void testSerializedJsonNullEqualsNull() {
		assertThat(jsonWriter.serialize(topic, null)).isEqualTo(null);
	}

	@Test
	void testDeserializedStringNullEqualsNull() {
		assertThat(stringReader.deserialize(topic, null)).isEqualTo(null);
	}

	@Test
	void testDeserializedJsonNullEqualsNull() {
		assertThat(jsonReader.deserialize(topic, null)).isEqualTo(null);
	}

	@Test
	void testExtraFieldIgnored() {
		JacksonJsonDeserializer<DummyEntity> deser = new JacksonJsonDeserializer<>(DummyEntity.class);
		assertThat(deser.deserialize(topic, "{\"intValue\":1,\"extra\":2}".getBytes()))
				.isInstanceOf(DummyEntity.class);
		deser.close();
	}

	@Test
	void retryKeepsTheDeclaredTypeAfterJsonReadFailure() {
		Headers headers = new RecordHeaders();
		headers.add("__TypeId__", Integer.class.getName().getBytes(StandardCharsets.UTF_8));
		// Without the type header, the retry would read this value as a Long.
		byte[] data = this.jsonWriter.serialize(this.topic, (long) Integer.MAX_VALUE + 1);
		RetryPolicy policy = RetryPolicy.builder().maxRetries(1).delay(Duration.ZERO).build();
		var reader = spy(new JacksonJsonDeserializer<>(Object.class));
		try (var retry = new RetryingDeserializer<>(reader, new RetryTemplate(policy))) {
			assertThatExceptionOfType(SerializationException.class)
					.isThrownBy(() -> retry.deserialize(this.topic, headers, data));
			verify(reader, times(2)).deserialize(this.topic, headers, data);
			assertThat(headers.lastHeader("__TypeId__")).isNotNull();
		}
	}

	@Test
	void removesTypeHeadersAfterSuccessfulJsonRead() {
		Headers headers = new RecordHeaders();
		byte[] data = this.jsonWriter.serialize(this.topic, headers, 42);
		assertThat(headers.lastHeader("__TypeId__")).isNotNull();
		try (var reader = new JacksonJsonDeserializer<>()) {
			assertThat(reader.deserialize(this.topic, headers, data)).isEqualTo(42);
			assertThat(headers.lastHeader("__TypeId__")).isNull();
		}
	}

	@Test
	void testDeserTypeHeadersConfig() {
		this.jsonReader.configure(Collections.singletonMap(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false), false);
		assertThat(KafkaTestUtils.getPropertyValue(this.jsonReader, "typeMapper.typePrecedence"))
			.isEqualTo(JacksonJavaTypeMapper.TypePrecedence.INFERRED);
		DirectFieldAccessor dfa = new DirectFieldAccessor(this.jsonReader);
		dfa.setPropertyValue("configured", false);
		this.jsonReader.configure(Collections.singletonMap(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, true), false);
		assertThat(KafkaTestUtils.getPropertyValue(this.jsonReader, "typeMapper.typePrecedence"))
			.isEqualTo(JacksonJavaTypeMapper.TypePrecedence.TYPE_ID);
		dfa.setPropertyValue("configured", false);
		this.jsonReader.configure(Collections.singletonMap(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false), false);
		assertThat(KafkaTestUtils.getPropertyValue(this.jsonReader, "typeMapper.typePrecedence"))
			.isEqualTo(JacksonJavaTypeMapper.TypePrecedence.INFERRED);
		this.jsonReader.setUseTypeHeaders(true);
		dfa.setPropertyValue("configured", false);
		this.jsonReader.configure(Collections.emptyMap(), false);
		assertThat(KafkaTestUtils.getPropertyValue(this.jsonReader, "typeMapper.typePrecedence"))
			.isEqualTo(JacksonJavaTypeMapper.TypePrecedence.TYPE_ID);
		this.jsonReader.setTypeMapper(new DefaultJacksonJavaTypeMapper());
		dfa.setPropertyValue("configured", false);
		dfa.setPropertyValue("setterCalled", false);
		this.jsonReader.configure(Collections.singletonMap(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, true), false);
		assertThat(KafkaTestUtils.getPropertyValue(this.jsonReader, "typeMapper.typePrecedence"))
			.isEqualTo(JacksonJavaTypeMapper.TypePrecedence.INFERRED);
	}

	@Test
	void testDeserializerTypeInference() {
		JacksonJsonSerializer<List<String>> ser = new JacksonJsonSerializer<>();
		JacksonJsonDeserializer<List<String>> de = new JacksonJsonDeserializer<>(List.class);
		List<String> dummy = Arrays.asList("foo", "bar", "baz");
		assertThat(de.deserialize(topic, ser.serialize(topic, dummy))).isEqualTo(dummy);
		ser.close();
		de.close();
	}

	@Test
	void testDeserializerTypeReference() {
		JacksonJsonSerializer<List<DummyEntity>> ser = new JacksonJsonSerializer<>();
		JacksonJsonDeserializer<List<DummyEntity>> de = new JacksonJsonDeserializer<>(new TypeReference<>() {

		});
		List<DummyEntity> dummy = Arrays.asList(this.entityArray);
		assertThat(de.deserialize(this.topic, ser.serialize(this.topic, dummy))).isEqualTo(dummy);
		ser.close();
		de.close();
	}

	@Test
	void testDeserializerTypeForcedType() {
		JacksonJsonSerializer<List<Parent>> ser = new JacksonJsonSerializer<>(new TypeReference<List<Parent>>() { });
		JacksonJsonDeserializer<List<Parent>> de = new JacksonJsonDeserializer<>(new TypeReference<List<Parent>>() { });
		List<Parent> dummy = Arrays.asList(new Child(1), new Parent(2));
		assertThat(de.deserialize(this.topic, ser.serialize(this.topic, dummy))).isEqualTo(dummy);
		ser.close();
		de.close();
	}

	@Test
	void jsonNode() throws IOException {
		JacksonJsonSerializer<Object> ser = new JacksonJsonSerializer<>();
		JacksonJsonDeserializer<JsonNode> de = new JacksonJsonDeserializer<>();
		de.configure(Collections.singletonMap(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, JsonNode.class), false);
		DummyEntity dummy = new DummyEntity();
		byte[] serialized = ser.serialize("foo", dummy);
		JsonNode node = new ObjectMapper().reader().readTree(serialized);
		Headers headers = new RecordHeaders();
		serialized = ser.serialize("foo", headers, node);
		de.deserialize("foo", headers, serialized);
	}

	@Test
	void testPreExistingHeaders() {
		JacksonJsonSerializer<? super Foo> ser = new JacksonJsonSerializer<>();
		Headers headers = new RecordHeaders();
		ser.serialize("", headers, new Foo());
		byte[] data = ser.serialize("", headers, new Bar());
		JacksonJsonDeserializer<? super Foo> deser = new JacksonJsonDeserializer<>();
		deser.setRemoveTypeHeaders(false);
		deser.addTrustedPackages(this.getClass().getPackage().getName());
		assertThat(deser.deserialize("", headers, data)).isInstanceOf(Bar.class);
		assertThat(headers.headers(DefaultJacksonJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME)).hasSize(1);
		ser.close();
		deser.close();
	}

	@Test
	void testDontUseTypeHeaders() {
		JacksonJsonSerializer<? super Foo> ser = new JacksonJsonSerializer<>();
		Headers headers = new RecordHeaders();
		byte[] data = ser.serialize("", headers, new Bar());
		JacksonJsonDeserializer<? super Foo> deser = new JacksonJsonDeserializer<>(Foo.class);
		deser.setRemoveTypeHeaders(false);
		deser.setUseTypeHeaders(false);
		deser.addTrustedPackages(this.getClass().getPackage().getName());
		assertThat(deser.deserialize("", headers, data)).isExactlyInstanceOf(Foo.class);
		assertThat(headers.headers(DefaultJacksonJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME)).hasSize(1);
		ser.close();
		deser.close();
	}

	@SuppressWarnings("unchecked")
	@Test
	void testParseTrustedPackages() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = Collections.singletonMap(JacksonJsonDeserializer.TRUSTED_PACKAGES, "foo, bar, \tbaz");
		deser.configure(props, false);
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
				.contains("foo", "bar", "baz");
	}

	@SuppressWarnings("unchecked")
	@Test
	void testTrustMappingPackages() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = Collections.singletonMap(JacksonJsonDeserializer.TYPE_MAPPINGS,
				"foo:" + Foo.class.getName());
		deser.configure(props, false);
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
				.contains(Foo.class.getPackageName());
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
			.contains(Foo.class.getPackageName() + ".*");
	}

	@SuppressWarnings("unchecked")
	@Test
	void testTrustMappingPackagesForArray() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = Collections.singletonMap(JacksonJsonDeserializer.TYPE_MAPPINGS,
				"foo:" + Foo[].class.getName());
		deser.configure(props, false);
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
				.contains(Foo.class.getPackageName());
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
			.contains(Foo.class.getPackageName() + ".*");
	}

	@SuppressWarnings("unchecked")
	@Test
	void testTrustMappingPackagesWithAll() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = Map.of(
				JacksonJsonDeserializer.TRUSTED_PACKAGES, "*",
				JacksonJsonDeserializer.TYPE_MAPPINGS, "foo:" + Foo.class.getName());
		deser.configure(props, false);
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class)).isEmpty();
	}

	@SuppressWarnings("unchecked")
	@Test
	void testTrustMappingPackagesMapper() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		DefaultJacksonJavaTypeMapper mapper = new DefaultJacksonJavaTypeMapper();
		mapper.setIdClassMapping(Collections.singletonMap("foo", Foo.class));
		deser.setTypeMapper(mapper);
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
				.contains(Foo.class.getPackageName());
		assertThat(KafkaTestUtils.getPropertyValue(deser, "typeMapper.trustedPackages", Set.class))
			.contains(Foo.class.getPackageName() + ".*");
	}

	@Test
	void testTypeFunctionViaProperties() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = new HashMap<>();
		props.put(JacksonJsonDeserializer.KEY_TYPE_METHOD, getClass().getName() + ".stringType");
		props.put(JacksonJsonDeserializer.VALUE_TYPE_METHOD, getClass().getName() + ".fooBarJavaType");
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");
		deser.configure(props, false);
		assertThat(deser.deserialize("", "{\"foo\":\"bar\"}".getBytes())).isInstanceOf(Foo.class);
		assertThat(deser.deserialize("", new RecordHeaders(), "{\"bar\":\"baz\"}".getBytes()))
				.isInstanceOf(Bar.class);

		new DirectFieldAccessor(deser).setPropertyValue("configured", false);
		deser.configure(props, true);
		assertThat(deser.deserialize("", new RecordHeaders(), "\"foo\"".getBytes()))
				.isEqualTo("foo");
		deser.close();
	}

	@Test
	void testTypeResolverViaProperties() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		Map<String, Object> props = new HashMap<>();
		props.put(JacksonJsonDeserializer.KEY_TYPE_METHOD, getClass().getName() + ".stringTypeForTopic");
		props.put(JacksonJsonDeserializer.VALUE_TYPE_METHOD, getClass().getName() + ".fooBarJavaTypeForTopic");
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");
		deser.configure(props, false);
		assertThat(deser.deserialize("", "{\"foo\":\"bar\"}".getBytes())).isInstanceOf(Foo.class);
		assertThat(deser.deserialize("", new RecordHeaders(), "{\"bar\":\"baz\"}".getBytes()))
				.isInstanceOf(Bar.class);

		new DirectFieldAccessor(deser).setPropertyValue("configured", false);
		deser.configure(props, true);
		assertThat(deser.deserialize("", new RecordHeaders(), "\"foo\"".getBytes()))
				.isEqualTo("foo");
		deser.close();
	}

	@Test
	void testTypeFunctionDirect() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>()
				.trustedPackages("*")
				.typeFunction(JsonSerializationTests::fooBarJavaType);
		assertThat(deser.deserialize("", "{\"foo\":\"bar\"}".getBytes())).isInstanceOf(Foo.class);
		assertThat(deser.deserialize("", new RecordHeaders(), "{\"bar\":\"baz\"}".getBytes()))
				.isInstanceOf(Bar.class);
		deser.close();
	}

	@Test
	void testTypeResolverDirect() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>()
				.trustedPackages("*")
				.typeResolver(JsonSerializationTests::fooBarJavaTypeForTopic);
		assertThat(deser.deserialize("", "{\"foo\":\"bar\"}".getBytes())).isInstanceOf(Foo.class);
		assertThat(deser.deserialize("", new RecordHeaders(), "{\"bar\":\"baz\"}".getBytes()))
				.isInstanceOf(Bar.class);
		deser.close();
	}

	@Test
	void testCopyWithType() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		JacksonJsonSerializer<Object> ser = new JacksonJsonSerializer<>();
		JacksonJsonDeserializer<Parent> typedDeser = deser.copyWithType(Parent.class);
		JacksonJsonSerializer<Parent> typedSer = ser.copyWithType(Parent.class);
		Child serializedValue = new Child(1);
		assertThat(typedDeser.deserialize("", typedSer.serialize("", serializedValue))).isEqualTo(serializedValue);
		deser.close();
		ser.close();
		typedDeser.close();
		typedSer.close();
	}

	@Test
	void testCopyWithTypeKeepsTypeResolver() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>()
				.trustedPackages("*")
				.typeResolver(JsonSerializationTests::fooBarJavaTypeForTopic);
		JacksonJsonDeserializer<Object> copy = deser.copyWithType(Object.class);
		assertThat(copy.deserialize("", "{\"foo\":\"bar\"}".getBytes())).isInstanceOf(Foo.class);
		assertThat(copy.deserialize("", new RecordHeaders(), "{\"bar\":\"baz\"}".getBytes()))
				.isInstanceOf(Bar.class);
		deser.close();
		copy.close();
	}

	@Test
	void configRejectedIgnoredAfterPropertiesSet() {
		JacksonJsonDeserializer<Object> deser = new JacksonJsonDeserializer<>();
		deser.setUseTypeHeaders(false);
		Map<String, Object> configs = Map.of(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, true);
		assertThatIllegalStateException().isThrownBy(() -> deser.configure(configs, false));
		assertThat(KafkaTestUtils.getPropertyValue(deser, "useTypeHeaders", Boolean.class)).isFalse();
		JacksonJsonSerializer<Object> ser = new JacksonJsonSerializer<>();
		ser.setAddTypeInfo(false);
		Map<String, Object> configs2 = Map.of(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, true);
		assertThatIllegalStateException().isThrownBy(() -> ser.configure(configs2, false));
	}

	@Test
	void typeMappingHonoredWhenClassLoadedByDifferentClassLoader() throws Exception {
		DefaultJacksonJavaTypeMapper mapper = new DefaultJacksonJavaTypeMapper();
		mapper.setIdClassMapping(Map.of("my-alias", Foo.class));

		URL codeSourceUrl = Foo.class.getProtectionDomain().getCodeSource().getLocation();
		try (URLClassLoader isolatedLoader = new URLClassLoader(new URL[] { codeSourceUrl }, null)) {
			Class<?> reloadedClass = isolatedLoader.loadClass(Foo.class.getName());
			assertThat(reloadedClass).isNotSameAs(Foo.class);

			Headers headers = new RecordHeaders();
			mapper.fromClass(reloadedClass, headers);

			String typeHeader = new String(headers.lastHeader("__TypeId__").value(), StandardCharsets.UTF_8);
			assertThat(typeHeader).isEqualTo("my-alias");
		}
	}

	@Test
	void serializeWithNullDataOrHeaders() {

		try (JacksonJsonSerializer<Object> serializer = new JacksonJsonSerializer<>()) {

			assertThat(serializer.serialize("topic", null)).isNull();
			assertThat(serializer.serialize("topic", new RecordHeaders(), null)).isNull();
		}
	}

	public static JavaType fooBarJavaType(byte[] data, Headers headers) {
		if (data[0] == '{' && data[1] == 'f') {
			return TypeFactory.createDefaultInstance().constructType(Foo.class);
		}
		else {
			return TypeFactory.createDefaultInstance().constructType(Bar.class);
		}
	}

	public static JavaType fooBarJavaTypeForTopic(String topic, byte[] data, Headers headers) {
		if (data[0] == '{' && data[1] == 'f') {
			return TypeFactory.createDefaultInstance().constructType(Foo.class);
		}
		else {
			return TypeFactory.createDefaultInstance().constructType(Bar.class);
		}
	}

	public static JavaType stringType(byte[] data, Headers headers) {
		return TypeFactory.createDefaultInstance().constructType(String.class);
	}

	public static JavaType stringTypeForTopic(String topic, byte[] data, Headers headers) {
		return TypeFactory.createDefaultInstance().constructType(String.class);
	}

	static class DummyEntityJsonDeserializer extends JacksonJsonDeserializer<DummyEntity> {

	}

	static class DummyEntityArrayJsonDeserializer extends JacksonJsonDeserializer<DummyEntity[]> {

	}

	public static class Foo {

		public String foo = "foo";

	}

	public static class Bar extends Foo {

		public String bar = "bar";

	}

	@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
	@JsonSubTypes({
		@JsonSubTypes.Type(value = Parent.class, name = "parent"),
		@JsonSubTypes.Type(value = Child.class, name = "child")
	})
	public static class Parent {
		@JsonProperty
		private int number;

		Parent() { }

		Parent(int number) {
			this.number = number;
		}

		@Override
		public boolean equals(Object o) {
			if (o == null || !getClass().equals(o.getClass())) {
				return false;
			}
			Parent parent = (Parent) o;
			return number == parent.number;
		}

		@Override
		public int hashCode() {
			return Objects.hash(number);
		}
	}

	public static class Child extends Parent {
		Child() { }

		Child(int number) {
			super(number);
		}

	}

}
