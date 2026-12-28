/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.serializer;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import org.springframework.core.log.LogAccessor;
import org.springframework.util.Assert;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

/**
 * Base class with common code for delegating by topic serialization.
 *
 * @param <T> the type.
 *
 * @author Gary Russell
 * @author Wang Zhiyang
 * @author Sanghyeok An
 * @author Borahm Lee
 * @author Rene Choi
 * @author sjack z
 * @author Kanaiya Thacker
 *
 * @since 2.8
 *
 */
public abstract class DelegatingByTopicSerialization<T extends Closeable> implements Closeable {

	private static final String UNCHECKED = "unchecked";

	private static final LogAccessor LOGGER = new LogAccessor(LogFactory.getLog(DelegatingByTopicSerialization.class));

	/**
	 * Name of the configuration property containing the serialization selector map for
	 * values with format {@code selector:class,...}.
	 */
	public static final String VALUE_SERIALIZATION_TOPIC_CONFIG = "spring.kafka.value.serialization.bytopic.config";

	/**
	 * Name of the configuration property containing the serialization topic pattern map for
	 * keys with format {@code pattern:class,...}.
	 */
	public static final String KEY_SERIALIZATION_TOPIC_CONFIG = "spring.kafka.key.serialization.bytopic.config";

	/**
	 * Name of the default delegate for keys when no topic name match is fount.
	 */
	public static final String VALUE_SERIALIZATION_TOPIC_DEFAULT = "spring.kafka.value.serialization.bytopic.default";

	/**
	 * Name of the default delegate for keys when no topic name match is fount.
	 */
	public static final String KEY_SERIALIZATION_TOPIC_DEFAULT = "spring.kafka.key.serialization.bytopic.default";

	/**
	 * Set to false to make topic pattern matching case-insensitive.
	 */
	public static final String CASE_SENSITIVE = "spring.kafka.value.serialization.bytopic.case.insensitive";

	private final Map<Pattern, T> delegates = Collections.synchronizedMap(new LinkedHashMap<>());

	private final Set<String> patterns = ConcurrentHashMap.newKeySet();

	private @Nullable T defaultDelegate;

	private boolean forKeys;

	private boolean cased = true;

	public DelegatingByTopicSerialization() {
	}

	public DelegatingByTopicSerialization(Map<Pattern, T> delegates, @Nullable T defaultDelegate) {
		Assert.notNull(delegates, "'delegates' cannot be null");
		Assert.notNull(defaultDelegate, "'defaultDelegate' cannot be null");
		this.delegates.putAll(delegates);
		delegates.keySet().forEach(pattern -> Assert.isTrue(this.patterns.add(pattern.pattern()),
				"Duplicate pattern: " + pattern.pattern()));
		this.defaultDelegate = defaultDelegate;
	}

	/**
	 * Set to false to make topic name matching case insensitive.
	 * @param caseSensitive false for case insensitive.
	 */
	public void setCaseSensitive(boolean caseSensitive) {
		this.cased = caseSensitive;
	}

	@SuppressWarnings(UNCHECKED)
	protected void configure(Map<String, ?> configs, boolean isKey) {
		if (!this.delegates.isEmpty()) {
			this.delegates.values().forEach(delegate -> configureDelegate(configs, isKey, delegate));
		}
		this.forKeys = isKey;
		Object insensitive = configs.get(CASE_SENSITIVE);
		if (insensitive instanceof String insensitiveString) {
			this.cased = Boolean.parseBoolean(insensitiveString);
		}
		else if (insensitive instanceof Boolean insensitiveBoolean) {
			this.cased = insensitiveBoolean;
		}
		String configKey = defaultKey();
		if (configs.containsKey(configKey)) {
			buildDefault(configs, configKey, isKey, configs.get(configKey));
		}
		else if (this.defaultDelegate != null) {
			configureDelegate(configs, isKey, this.defaultDelegate);
		}
		configKey = configKey();
		Object value = configs.get(configKey);
		if (value == null) {
			return;
		}
		else if (value instanceof Map) {
			processMap(configs, isKey, configKey, (Map<Object, Object>) value);
		}
		else if (value instanceof String mappings) {
			this.delegates.putAll(createDelegates(mappings, configs, isKey));
		}
		else {
			throw new IllegalStateException(
					configKey + " must be a map or String, not " + value.getClass());
		}
	}

	@NonNull
	private String defaultKey() {
		return this.forKeys ? KEY_SERIALIZATION_TOPIC_DEFAULT : VALUE_SERIALIZATION_TOPIC_DEFAULT;
	}

	private String configKey() {
		return this.forKeys ? KEY_SERIALIZATION_TOPIC_CONFIG : VALUE_SERIALIZATION_TOPIC_CONFIG;
	}

	private void processMap(Map<String, ?> configs, boolean isKey, String configKey, Map<Object, Object> value) {
		value.forEach((key, delegate) -> {
			Pattern pattern = obtainPattern(key);
			build(configs, isKey, configKey, delegate, pattern);
		});
	}

	@SuppressWarnings(UNCHECKED)
	protected void build(Map<String, ?> configs, boolean isKey, String configKey, Object delegate, Pattern pattern) {

		if (isInstance(delegate)) {
			if (!this.patterns.add(pattern.pattern())) {
				LOGGER.debug(() -> "Delegate already configured for " + pattern.pattern());
				return;
			}
			this.delegates.put(pattern, (T) delegate);
			configureDelegate(configs, isKey, (T) delegate);
		}
		else if (delegate instanceof Class<?> clazz) {
			instantiateAndConfigure(configs, isKey, this.delegates, pattern, clazz);
		}
		else if (delegate instanceof String className) {
			createInstanceAndConfigure(configs, isKey, this.delegates, pattern, className);
		}
		else {
			throw new IllegalStateException(configKey
					+ " map entries must be Serializers or class names, not " + delegate.getClass());
		}
	}

	@SuppressWarnings(UNCHECKED)
	protected void buildDefault(Map<String, ?> configs, String configKey, boolean isKey, Object delegate) {

		if (isInstance(delegate)) {
			this.defaultDelegate = configureDelegate(configs, isKey, (T) delegate);
		}
		else if (delegate instanceof Class<?> clazz) {
			this.defaultDelegate = instantiateAndConfigure(configs, isKey, this.delegates, null, clazz);
		}
		else if (delegate instanceof String className) {
			this.defaultDelegate = createInstanceAndConfigure(configs, isKey, this.delegates, null, className);
		}
		else {
			throw new IllegalStateException(configKey
					+ " map entries must be Serializers or class names, not " + delegate.getClass());
		}
	}

	/**
	 * Configure the delegate.
	 *
	 * @param configs the configs.
	 * @param isKey true if this is for keys.
	 * @param delegate the delegate.
	 * @return the delegate.
	 */
	protected abstract T configureDelegate(Map<String, ?> configs, boolean isKey, T delegate);

	/**
	 * Return true if this object is an instance of T.
	 * @param delegate the delegate.
	 * @return true if a T.
	 */
	protected abstract boolean isInstance(Object delegate);

	private Map<Pattern, T> createDelegates(String mappings, Map<String, ?> configs, boolean isKey) {

		Map<Pattern, T> delegateMap = new LinkedHashMap<>();
		String[] array = StringUtils.commaDelimitedListToStringArray(mappings);
		for (String entry : array) {
			String[] split = entry.split(":");
			Assert.isTrue(split.length == 2, "Each comma-delimited selector entry must have exactly one ':'");
			createInstanceAndConfigure(configs, isKey, delegateMap, obtainPattern(split[0]), split[1]);
		}
		return delegateMap;
	}

	@Nullable
	private T createInstanceAndConfigure(Map<String, ?> configs, boolean isKey,
			Map<Pattern, T> delegates2, @Nullable Pattern pattern, String className) {

		try {
			Class<?> clazz = ClassUtils.forName(className.trim(), ClassUtils.getDefaultClassLoader());
			return instantiateAndConfigure(configs, isKey, delegates2, pattern, clazz);
		}
		catch (ClassNotFoundException | LinkageError e) {
			throw new IllegalArgumentException(e);
		}
	}

	private Pattern obtainPattern(Object key) {
		if (key instanceof Pattern pattern) {
			return pattern;
		}
		else if (key instanceof String regex) {
			if (this.cased) {
				return Pattern.compile(regex.trim());
			}
			else {
				return Pattern.compile(regex.trim(), Pattern.CASE_INSENSITIVE);
			}
		}
		else {
			throw new IllegalStateException("Map key must be a Pattern or a String, not a " + key.getClass());
		}
	}

	protected @Nullable T instantiateAndConfigure(Map<String, ?> configs, boolean isKey, Map<Pattern, T> delegates2,
			@Nullable Pattern pattern, Class<?> clazz) {

		if (pattern != null && !this.patterns.add(pattern.pattern())) {
			LOGGER.debug(() -> "Delegate already configured for " + pattern.pattern());
			return null;
		}
		try {
			@SuppressWarnings(UNCHECKED)
			T delegate = (T) clazz.getDeclaredConstructor().newInstance();
			configureDelegate(configs, isKey, delegate);
			if (pattern != null) {
				delegates2.put(pattern, delegate);
			}
			return delegate;
		}
		catch (Exception e) {
			throw new IllegalArgumentException(e);
		}
	}

	public void addDelegate(Pattern pattern, T serializer) {
		this.delegates.put(pattern, serializer);
	}

	@Nullable
	public T removeDelegate(Pattern pattern) {
		synchronized (this.delegates) {
			T removed = this.delegates.remove(pattern);
			if (removed != null && this.delegates.keySet().stream()
					.noneMatch(candidate -> candidate.pattern().equals(pattern.pattern()))) {
				this.patterns.remove(pattern.pattern());
			}
			return removed;
		}
	}

	/**
	 * Determine the delegate for the topic.
	 * @param topic the topic.
	 * @return the delegate.
	 */
	protected T findDelegate(String topic) {
		T delegate = null;
		synchronized (this.delegates) {
			for (Entry<Pattern, T> entry : this.delegates.entrySet()) {
				if (entry.getKey().matcher(topic).matches()) {
					delegate = entry.getValue();
					break;
				}
			}
		}
		if (delegate == null) {
			delegate = this.defaultDelegate;
		}
		if (delegate == null) {
			throw new IllegalStateException(
					"No (de)serializer found for topic '" + topic + "'");
		}
		return delegate;
	}

	@Override
	public void close() {
		this.delegates.values().forEach(this::closeDelegate);
		closeDelegate(this.defaultDelegate);
	}

	private void closeDelegate(@Nullable T delegate) {
		if (delegate == null) {
			return;
		}
		try {
			delegate.close();
		}
		catch (IOException ex) {
			LOGGER.error(ex, () -> "Failed to close " + delegate);
		}
	}

}
