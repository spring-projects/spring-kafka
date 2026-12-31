/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.support.micrometer;

import java.util.Collections;
import java.util.Map;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * @author Vasyl Sarzhynskyi
 * @author DongKi Kim
 */
public class MicrometerHolderTests {

	@SuppressWarnings("unchecked")
	@Test
	void testMicrometerHolderRecordSuccessWorksGracefullyAfterDestroy() {
		MeterRegistry meterRegistry = new SimpleMeterRegistry();
		ApplicationContext ctx = mock(ApplicationContext.class);
		ObjectProvider<MeterRegistry> beanProvider = mock(ObjectProvider.class);
		given(ctx.getBeanProvider(MeterRegistry.class)).willReturn(beanProvider);
		Timer.Sample sample = mock(Timer.Sample.class);
		given(beanProvider.getIfUnique()).willReturn(meterRegistry);

		MicrometerHolder micrometerHolder = new MicrometerHolder(ctx, "holderName",
				"timerName", "timerDesc", r -> Collections.emptyMap());
		Map<String, Timer> meters = (Map<String, Timer>) ReflectionTestUtils.getField(micrometerHolder, "meters");
		assertThat(meters).hasSize(1);

		micrometerHolder.success(sample);
		micrometerHolder.destroy();

		meters = (Map<String, Timer>) ReflectionTestUtils.getField(micrometerHolder, "meters");
		assertThat(meters).hasSize(0);

		micrometerHolder.success(sample);

		verify(ctx, times(1)).getBeanProvider(any(Class.class));
		verify(sample, times(1)).stop(any(Timer.class));
		verifyNoMoreInteractions(ctx, sample);
	}

	@Test
	void destroyRemovesRecordSpecificTimers() {
		try (GenericApplicationContext context = new GenericApplicationContext()) {
			SimpleMeterRegistry registry = new SimpleMeterRegistry();
			context.registerBean(MeterRegistry.class, () -> registry);
			context.refresh();
			MicrometerHolder holder = new MicrometerHolder(context, "listener",
					"spring.kafka.listener", "Kafka Listener Timer",
					record -> Map.of("topic", record == null ? "none" : record.toString()));
			Timer unrelated = Timer.builder("spring.kafka.listener")
					.tags("name", "otherListener", "result", "success", "exception", "none",
							"topic", "none")
					.register(registry);

			holder.success(holder.start(), "one");
			holder.success(holder.start(), "two");
			holder.failure(holder.start(), "IllegalStateException", "one");
			holder.failure(holder.start(), "IllegalArgumentException");

			assertThat(registry.find("spring.kafka.listener").tag("name", "listener").timers()).hasSize(5);
			holder.destroy();

			assertThat(registry.find("spring.kafka.listener").timers()).containsExactly(unrelated);
		}
	}

	@Test
	void multiReg() {
		assertThatIllegalStateException().isThrownBy(() -> new MicrometerHolder(
					new AnnotationConfigApplicationContext(Config1.class), "", "", "", r -> Collections.emptyMap()))
				.withMessage("No micrometer registry present (or more than one and "
						+ "there is not exactly one marked with @Primary)");
	}

	@Test
	void twoPrimaries() {
		assertThatIllegalStateException().isThrownBy(() -> new MicrometerHolder(
					new AnnotationConfigApplicationContext(Config2.class), "", "", "", r -> Collections.emptyMap()))
			.withMessageContaining("more than one 'primary' bean");
	}

	@Test
	void primary() {
		AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext(Config3.class);
		MicrometerHolder micrometerHolder = new MicrometerHolder(ctx, "holderName",
				"timerName", "timerDesc", r -> Collections.emptyMap());
		@SuppressWarnings("unchecked")
		Map<String, Timer> meters = (Map<String, Timer>) ReflectionTestUtils.getField(micrometerHolder, "meters");
		assertThat(meters).hasSize(1);
	}

	static class Config1 {

		@Bean
		MeterRegistry reg1() {
			return new SimpleMeterRegistry();
		}

		@Bean
		MeterRegistry reg2() {
			return new SimpleMeterRegistry();
		}

	}

	static class Config2 {

		@Bean
		@Primary
		MeterRegistry reg1() {
			return new SimpleMeterRegistry();
		}

		@Bean
		@Primary
		MeterRegistry reg2() {
			return new SimpleMeterRegistry();
		}

	}

	static class Config3 {

		@Bean
		@Primary
		MeterRegistry reg1() {
			return new SimpleMeterRegistry();
		}

		@Bean
		MeterRegistry reg2() {
			return new SimpleMeterRegistry();
		}

	}

}
