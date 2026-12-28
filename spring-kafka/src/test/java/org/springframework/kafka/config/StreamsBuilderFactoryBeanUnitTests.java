/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.config;

import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.streams.GroupProtocol;
import org.apache.kafka.streams.KafkaClientSupplier;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Unit tests for {@link StreamsBuilderFactoryBean}.
 *
 * @author chjpooh2002
 */
class StreamsBuilderFactoryBeanUnitTests {

	@Test
	@ResourceLock(Resources.LOCALE)
	void groupProtocolIsIndependentOfDefaultLocale() throws Exception {
		KafkaStreamsConfiguration configuration = new KafkaStreamsConfiguration(Map.of(
				StreamsConfig.APPLICATION_ID_CONFIG, "test-group-protocol-locale",
				StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"));
		StreamsBuilderFactoryBean factoryBean = new StreamsBuilderFactoryBean(configuration);
		factoryBean.setGroupProtocol(GroupProtocol.CLASSIC);

		AtomicReference<StreamsConfig> capturedConfig = new AtomicReference<>();
		factoryBean.setKafkaStreamsCustomizer(new KafkaStreamsCustomizer() {

			@Override
			public KafkaStreams initKafkaStreams(Topology topology, Properties properties,
					KafkaClientSupplier clientSupplier) {
				capturedConfig.set(new StreamsConfig(properties));
				return mock();
			}

			@Override
			public void customize(KafkaStreams kafkaStreams) {
			}

		});

		Locale original = Locale.getDefault();
		try {
			Locale.setDefault(Locale.forLanguageTag("tr-TR"));
			factoryBean.afterPropertiesSet();
			StreamsBuilder builder = factoryBean.getObject();
			builder.stream("test-topic");
			factoryBean.afterSingletonsInstantiated();
			factoryBean.start();

			assertThat(capturedConfig.get()).isNotNull();
			assertThat(capturedConfig.get().getString(StreamsConfig.GROUP_PROTOCOL_CONFIG))
					.isEqualTo("classic");
		}
		finally {
			factoryBean.stop();
			Locale.setDefault(original);
		}
	}

}

