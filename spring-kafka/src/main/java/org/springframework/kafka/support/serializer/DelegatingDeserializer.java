/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;
import org.springframework.util.ClassUtils;
import org.springframework.util.ObjectUtils;
import org.springframework.util.StringUtils;

/**
 * A {@link Deserializer} that delegates to other deserializers based on a serialization
 * selector header. The selector header is supplied by the producer of each record; if it
 * does not match a configured delegate, the raw data is returned. To deserialize the
 * standard types for which the {@link DelegatingSerializer} sets the selector to the class
 * name, configure delegates with those class names as selectors.
 *
 * @author Gary Russell
 * @author Wang Zhiyang
 * @author Soby Chacko
 * @author Ngoc Nhan
 * @author Yingzi Zhang
 *
 * @since 2.3
 *
 */
public class DelegatingDeserializer implements Deserializer<Object> {

	private final Map<String, Deserializer<?>> delegates = new ConcurrentHashMap<>();

	private boolean forKeys;

	/**
	 * Construct an instance that will be configured in {@link #configure(Map, boolean)}
	 * with consumer properties
	 * {@link DelegatingSerializer#KEY_SERIALIZATION_SELECTOR_CONFIG} and
	 * {@link DelegatingSerializer#VALUE_SERIALIZATION_SELECTOR_CONFIG}.
	 */
	public DelegatingDeserializer() {
	}

	/**
	 * Construct an instance with the supplied mapping of selectors to delegate
	 * deserializers. Supply the selector in the
	 * {@link DelegatingSerializer#KEY_SERIALIZATION_SELECTOR} header for keys or the
	 * {@link DelegatingSerializer#VALUE_SERIALIZATION_SELECTOR} header for values.
	 * @param delegates the map of delegates.
	 */
	public DelegatingDeserializer(Map<String, Deserializer<?>> delegates) {
		this.delegates.putAll(delegates);
	}

	@SuppressWarnings("unchecked")
	@Override
	public void configure(Map<String, ?> configs, boolean isKey) {
		this.forKeys = isKey;
		String configKey = configKey();
		Object value = configs.get(configKey);
		if (value == null) {
			return;
		}
		if (value instanceof Map) {
			((Map<String, Object>) value).forEach((selector, deser) -> {
				if (deser instanceof Deserializer<?> clazz) {
					this.delegates.put(selector, clazz);
					clazz.configure(configs, isKey);
				}
				else if (deser instanceof Class<?> clazz) {
					instantiateAndConfigure(configs, isKey, this.delegates, selector, clazz);
				}
				else if (deser instanceof String className) {
					createInstanceAndConfigure(configs, isKey, this.delegates, selector, className);
				}
				else {
					throw new IllegalStateException(configKey
							+ " map entries must be Deserializers or class names, not "
							+ ObjectUtils.nullSafeClassName(deser));
				}
			});
		}
		else if (value instanceof String mappings) {
			this.delegates.putAll(createDelegates(mappings, configs, isKey));
		}
		else {
			throw new IllegalStateException(configKey + " must be a map or String, not " + value.getClass());
		}
	}

	private String configKey() {
		return this.forKeys
				? DelegatingSerializer.KEY_SERIALIZATION_SELECTOR_CONFIG
				: DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR_CONFIG;
	}

	protected static Map<String, Deserializer<?>> createDelegates(String mappings, Map<String, ?> configs,
			boolean isKey) {

		Map<String, Deserializer<?>> delegateMap = new HashMap<>();
		String[] array = StringUtils.commaDelimitedListToStringArray(mappings);
		for (String entry : array) {
			String[] split = entry.split(":");
			Assert.isTrue(split.length == 2, "Each comma-delimited selector entry must have exactly one ':'");
			createInstanceAndConfigure(configs, isKey, delegateMap, split[0], split[1]);
		}
		return delegateMap;
	}

	protected static void createInstanceAndConfigure(Map<String, ?> configs, boolean isKey,
			Map<String, Deserializer<?>> delegateMap, String selector, String className) {

		try {
			Class<?> clazz = ClassUtils.forName(className.trim(), ClassUtils.getDefaultClassLoader());
			instantiateAndConfigure(configs, isKey, delegateMap, selector, clazz);
		}
		catch (ClassNotFoundException | LinkageError e) {
			throw new IllegalArgumentException(e);
		}
	}

	protected static void instantiateAndConfigure(Map<String, ?> configs, boolean isKey,
			Map<String, Deserializer<?>> delegateMap, String selector, Class<?> clazz) {

		try {
			Deserializer<?> delegate = (Deserializer<?>) clazz.getDeclaredConstructor().newInstance();
			delegate.configure(configs, isKey);
			delegateMap.put(selector.trim(), delegate);
		}
		catch (Exception e) {
			throw new IllegalArgumentException(e);
		}
	}

	public void addDelegate(String selector, Deserializer<?> deserializer) {
		this.delegates.put(selector, deserializer);
	}

	@Nullable
	public Deserializer<?> removeDelegate(String selector) {
		return this.delegates.remove(selector);
	}

	@Override
	public @Nullable Object deserialize(String topic, byte @Nullable [] data) {
		throw new UnsupportedOperationException();
	}

	@Override
	public @Nullable Object deserialize(String topic, Headers headers, byte @Nullable [] data) {
		Deserializer<?> deserializer = getDeserializerByHeaders(headers);
		return deserializer == null ? data : deserializer.deserialize(topic, headers, data);
	}

	@Override
	public @Nullable Object deserialize(String topic, Headers headers, @Nullable ByteBuffer data) {
		Deserializer<?> deserializer = getDeserializerByHeaders(headers);
		return deserializer == null ? Utils.toNullableArray(data) : deserializer.deserialize(topic, headers, data);
	}

	private @Nullable Deserializer<?> getDeserializerByHeaders(Headers headers) {
		byte[] value = null;
		String selectorKey = selectorKey();
		Header header = headers.lastHeader(selectorKey);
		if (header != null) {
			value = header.value();
		}
		if (value == null) {
			throw new IllegalStateException("No '" + selectorKey + "' header present");
		}
		String selector = new String(value).replaceAll("\"", "");
		return this.delegates.get(selector);
	}

	private String selectorKey() {
		return this.forKeys
				? DelegatingSerializer.KEY_SERIALIZATION_SELECTOR
				: DelegatingSerializer.VALUE_SERIALIZATION_SELECTOR;
	}

	@Override
	public void close() {
		this.delegates.values().forEach(Deserializer::close);
	}

}
