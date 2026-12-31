/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.micrometer;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Timer.Builder;
import io.micrometer.core.instrument.Timer.Sample;
import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.context.ApplicationContext;
import org.springframework.util.Assert;

/**
 * A wrapper for micrometer timers when available on the class path.
 *
 * @author Gary Russell
 * @author DongKi Kim
 * @since 2.5
 *
 */
public final class MicrometerHolder {

	private static final String NONE_EXCEPTION_METERS_KEY = "none";

	private final Map<String, Timer> meters = new ConcurrentHashMap<>();

	private final Set<Timer> registeredTimers = ConcurrentHashMap.newKeySet();

	@SuppressWarnings("NullAway.Init")
	private final MeterRegistry registry;

	private final String timerName;

	private final String timerDesc;

	private final String name;

	private final Function<@Nullable Object, Map<String, String>> tagsProvider;

	/**
	 * Create an instance with the provided properties.
	 * @param context the application context from which to obtain the meter registry.
	 * @param name the value of the 'name' tag.
	 * @param timerName the timer name.
	 * @param timerDesc the timer description.
	 * @param tagsProvider the tags provider.
	 * @since 2.9.7
	 */
	public MicrometerHolder(@Nullable ApplicationContext context, String name,
			String timerName, String timerDesc, Function<@Nullable Object, Map<String, String>> tagsProvider) {

		Assert.notNull(tagsProvider, "'tagsProvider' cannot be null");
		if (context == null) {
			throw new IllegalStateException("No micrometer registry present");
		}
		MeterRegistry meterRegistry;
		try {
			meterRegistry = context.getBeanProvider(MeterRegistry.class).getIfUnique();
		}
		catch (NoUniqueBeanDefinitionException ex) {
			throw new IllegalStateException(ex);
		}
		if (meterRegistry != null) {
			this.registry = meterRegistry;
			this.timerName = timerName;
			this.timerDesc = timerDesc;
			this.name = name;
			this.tagsProvider = tagsProvider;
			buildTimer(NONE_EXCEPTION_METERS_KEY, null);
		}
		else {
			throw new IllegalStateException("No micrometer registry present (or more than one and "
					+ "there is not exactly one marked with @Primary)");
		}
	}

	/**
	 * Start the timer.
	 * @return the sample.
	 */
	public Object start() {
		return Timer.start(this.registry);
	}

	/**
	 * Record success.
	 * @param sample the sample.
	 * @see #start()
	 */
	public void success(Object sample) {
		Timer timer = this.meters.get(NONE_EXCEPTION_METERS_KEY);
		if (timer != null) {
			((Sample) sample).stop(timer);
		}
	}

	/**
	 * Record failure.
	 * @param sample the sample.
	 * @param exception the exception name.
	 * @see #start()
	 */
	public void failure(Object sample, String exception) {
		Timer timer = this.meters.get(exception);
		if (timer == null) {
			timer = buildTimer(exception, null);
		}
		((Sample) sample).stop(timer);
	}

	/**
	 * Record success.
	 * @param sample the sample.
	 * @param record the consumer record.
	 * @see #start()
	 */
	public void success(Object sample, Object record) {
		Timer timer = buildTimer("none", record);
		if (timer != null) {
			((Sample) sample).stop(timer);
		}
	}

	/**
	 * Record failure.
	 * @param sample the sample.
	 * @param exception the exception name.
	 * @param record the consumer record.
	 * @see #start()
	 */
	public void failure(Object sample, String exception, Object record) {
		Timer timer = buildTimer(exception, record);
		((Sample) sample).stop(timer);
	}

	private Timer buildTimer(String exception, @Nullable Object record) {
		Builder builder = Timer.builder(this.timerName)
			.description(this.timerDesc)
			.tag("name", this.name)
			.tag("result", exception.equals(NONE_EXCEPTION_METERS_KEY) ? "success" : "failure")
			.tag("exception", exception);
		Map<String, String> extra = this.tagsProvider.apply(record);
		if (extra != null && !extra.isEmpty()) {
			extra.forEach(builder::tag);
		}
		Timer registeredTimer = builder.register(this.registry);
		this.registeredTimers.add(registeredTimer);
		if (record == null) {
			this.meters.put(exception, registeredTimer);
		}
		return registeredTimer;
	}

	/**
	 * Remove the timers.
	 */
	public void destroy() {
		if (this.registry != null) {
			this.registeredTimers.forEach(this.registry::remove);
		}
		this.registeredTimers.clear();
		this.meters.clear();
	}

}
