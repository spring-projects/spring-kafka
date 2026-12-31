/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.support.serializer.testentities.DummyEntity;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the deprecated Jackson 2 {@link JsonDeserializer}.
 *
 * @author Yingzi Zhang
 */
@SuppressWarnings("removal")
public class JsonDeserializerTests {

	@Test
	void copyWithTypeKeepsTypeResolver() {
		JavaType entityType = new ObjectMapper().constructType(DummyEntity.class);
		JsonDeserializer<Object> deserializer = new JsonDeserializer<>()
				.typeResolver((topic, data, headers) -> entityType);
		JsonDeserializer<Object> copy = deserializer.copyWithType(Object.class);
		byte[] data = "{\"stringValue\":\"text\"}".getBytes();
		assertThat(copy.deserialize("topic", data)).isInstanceOf(DummyEntity.class);
		assertThat(copy.deserialize("topic", new RecordHeaders(), data)).isInstanceOf(DummyEntity.class);
		deserializer.close();
		copy.close();
	}

}
