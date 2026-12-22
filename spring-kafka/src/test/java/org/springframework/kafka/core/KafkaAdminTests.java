/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.core;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigOp.OpType;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.AlterPartitionReassignmentsResult;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.ConfigResource.Type;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.beans.DirectFieldAccessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Adrian Gygax
 * @author Anders Swanson
 * @author Minju Kim
 *
 * @since 1.3
 */
@SpringJUnitConfig
@DirtiesContext
public class KafkaAdminTests {

	@Autowired
	private KafkaAdmin admin;

	@Autowired
	private AdminClient adminClient;

	@Autowired
	private NewTopic topic1;

	@Autowired
	private NewTopic topic2;

	@Autowired
	private NewTopic topic3;

	@Autowired
	private NewTopic mismatchconfig;

	@Autowired
	private NewTopic dontCreateThisOne;

	@Test
	public void testTopicConfigs() {
		assertThat(topic1.configs()).containsEntry(
				TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT);
		assertThat(topic2.replicasAssignments())
			.isEqualTo(Collections.singletonMap(0, Collections.singletonList(0)));
		assertThat(topic2.configs()).containsEntry(
				TopicConfig.COMPRESSION_TYPE_CONFIG, "zstd");
		assertThat(TopicBuilder.name("foo")
					.replicas(3)
					.build().replicationFactor()).isEqualTo((short) 3);
		assertThat(topic3.replicasAssignments()).hasSize(3);
		assertThat(admin.newTopics()).doesNotContain(this.dontCreateThisOne);
	}

	@Test
	@Disabled
	public void testAddTopicsAndAddPartitions() throws Exception {
		Map<String, TopicDescription> results = this.admin.describeTopics("foo", "bar");
		results.forEach((name, td) -> assertThat(td.partitions()).hasSize(name.equals("foo") ? 2 : 1));
		new DirectFieldAccessor(this.topic1).setPropertyValue("numPartitions", Optional.of(4));
		new DirectFieldAccessor(this.topic2).setPropertyValue("numPartitions", Optional.of(3));
		this.admin.initialize();
		this.admin.setModifyTopicConfigs(true);

		int n = 0;
		await().until(() -> {
			results.putAll(this.admin.describeTopics("foo", "bar"));
			TopicDescription foo = results.values().stream()
					.filter(tp -> tp.name().equals("foo"))
					.findFirst()
					.get();
			TopicDescription bar = results.values().stream()
					.filter(tp -> tp.name().equals("bar"))
					.findFirst()
					.get();
			return foo.partitions().size() == 4 && bar.partitions().size() == 3;
		});
		results.forEach((name, td) -> assertThat(td.partitions()).hasSize(name.equals("foo") ? 4 : 3));
		new DirectFieldAccessor(this.topic1).setPropertyValue("numPartitions", Optional.of(5));
		this.admin.createOrModifyTopics(this.topic1,
				TopicBuilder.name("qux")
					.partitions(5)
					.build());
		results.clear();
		await().until(() -> {
			results.putAll(this.admin.describeTopics("foo", "qux"));
			TopicDescription foo = results.values().stream()
					.filter(tp -> tp.name().equals("foo"))
					.findFirst()
					.get();
			return foo.partitions().size() == 5;
		});
		results.forEach((name, td) -> assertThat(td.partitions()).hasSize(5));

		await().until(() -> {
			adminClient.incrementalAlterConfigs(
					Map.of(
							new ConfigResource(Type.TOPIC, "mismatchconfig"),
							List.of(new AlterConfigOp(new ConfigEntry("retention.bytes", "10"), OpType.SET),
									new AlterConfigOp(new ConfigEntry("retention.ms", "11"), OpType.SET))));
			DescribeConfigsResult describeConfigsResult = this.adminClient
					.describeConfigs(List.of(new ConfigResource(Type.TOPIC, "mismatchconfig")));
			Map<ConfigResource, org.apache.kafka.clients.admin.Config> configResourceConfigMap = describeConfigsResult.all()
					.get();
			return configResourceConfigMap.get(new ConfigResource(Type.TOPIC, "mismatchconfig")).get("retention.bytes").value().equals("10")
					&& configResourceConfigMap.get(new ConfigResource(Type.TOPIC, "mismatchconfig")).get("retention.ms").value().equals("11");
		});

		this.admin.createOrModifyTopics(mismatchconfig,
				TopicBuilder.name("noConfigAddLater")
						.partitions(2)
						.replicas(1)
						.config("retention.ms", "1000")
						.build());

		await().until(() -> {
			DescribeConfigsResult describeConfigsResult = this.adminClient
					.describeConfigs(List.of(new ConfigResource(Type.TOPIC, "mismatchconfig"),
							new ConfigResource(Type.TOPIC, "noConfigAddLater")));
			Map<ConfigResource, org.apache.kafka.clients.admin.Config> configResourceConfigMap = describeConfigsResult.all()
					.get();
			return configResourceConfigMap.get(new ConfigResource(Type.TOPIC, "mismatchconfig"))
					.get("retention.bytes").value().equals("1024")
					&& configResourceConfigMap.get(new ConfigResource(Type.TOPIC, "mismatchconfig"))
					.get("retention.ms").value().equals("1111")
					&& configResourceConfigMap.get(new ConfigResource(Type.TOPIC, "noConfigAddLater"))
					.get("retention.ms").value().equals("1000");
		});

		assertThatIllegalStateException().isThrownBy(() -> this.admin.createOrModifyTopics(mismatchconfig,
				TopicBuilder.name("noConfigAddLater")
						.partitions(2)
						.replicas(1)
						.config("no.such.config.key", "1000")
						.build()))
				.withMessageContaining("no.such.config.key");

	}

	@Test
	public void testDefaultPartsAndReplicas() throws Exception {
		try (AdminClient adminClient = AdminClient.create(this.admin.getConfigurationProperties())) {
			Map<String, TopicDescription> results = new HashMap<>();
			await().atMost(10, TimeUnit.SECONDS).until(() -> {
				try {
					DescribeTopicsResult topics = adminClient.describeTopics(Arrays.asList("optBoth", "optPart", "optRepl"));

					// Use CompletableFuture to handle the async operation
					CompletableFuture<Map<String, TopicDescription>> future =
							topics.allTopicNames().toCompletionStage().toCompletableFuture();

					try {
						Map<String, TopicDescription> topicNames = future.get(5, TimeUnit.SECONDS);
						results.putAll(topicNames);
						return true;
					}
					catch (ExecutionException ex) {
						if (ex.getCause() instanceof UnknownTopicOrPartitionException) {
							// Topics don't exist yet, so create them with correct replication factor
							return false;
						}
						throw ex;
					}
				}
				catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					return true;
				}
				catch (TimeoutException te) {
					// Timeout getting the future, try again
					return false;
				}
			});

			var topicDescription = results.get("optBoth");
			assertThat(topicDescription.partitions()).hasSize(1);
			assertThat(topicDescription.partitions().stream()
					.map(tpi -> tpi.replicas())
					.flatMap(nodes -> nodes.stream())
					.count()).isEqualTo(1);
			topicDescription = results.get("optPart");
			assertThat(topicDescription.partitions()).hasSize(1);
			assertThat(topicDescription.partitions().stream()
					.map(tpi -> tpi.replicas())
					.flatMap(nodes -> nodes.stream())
					.count()).isEqualTo(1);
			topicDescription = results.get("optRepl");
			assertThat(topicDescription.partitions()).hasSize(3);
			assertThat(topicDescription.partitions().stream()
					.map(tpi -> tpi.replicas())
					.flatMap(nodes -> nodes.stream())
					.count()).isEqualTo(3);
		}
	}

	@Test
	public void alreadyExists() throws Exception {
		AtomicReference<Method> addTopics = new AtomicReference<>();
		AtomicReference<Method> modifyTopics = new AtomicReference<>();
		ReflectionUtils.doWithMethods(KafkaAdmin.class, m -> {
			if (m.getName().equals("addTopics")) {
				m.setAccessible(true);
				addTopics.set(m);
			}
			else if (m.getName().equals("createMissingPartitions")) {
				m.setAccessible(true);
				modifyTopics.set(m);
			}
		});
		try (AdminClient adminClient = AdminClient.create(this.admin.getConfigurationProperties())) {
			addTopics.get().invoke(this.admin, adminClient, Collections.singletonList(this.topic1));
			modifyTopics.get().invoke(this.admin, adminClient, Collections.singletonMap(
					this.topic1.name(), NewPartitions.increaseTo(this.topic1.numPartitions())));
		}
	}

	@Test
	void toggleBootstraps() {
		Map<String, Object> config = new HashMap<>();
		config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "foo");
		KafkaAdmin admin = new KafkaAdmin(config);
		ABSwitchCluster bootstrapServersSupplier = new ABSwitchCluster("a,b,c", "d,e,f");
		admin.setBootstrapServersSupplier(bootstrapServersSupplier);
		assertThat(admin.getConfigurationProperties().get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG))
				.isEqualTo("a,b,c");
		bootstrapServersSupplier.secondary();
		assertThat(admin.getConfigurationProperties().get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG))
				.isEqualTo("d,e,f");
		bootstrapServersSupplier.primary();
		assertThat(admin.getConfigurationProperties().get(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG))
				.isEqualTo("a,b,c");
	}

	@Test
	void nullClusterId() {
		AdminClient mock = mock(AdminClient.class);
		DescribeClusterResult result = mock(DescribeClusterResult.class);
		KafkaFuture<String> fut = KafkaFuture.completedFuture(null);
		given(result.clusterId()).willReturn(fut);
		given(mock.describeCluster()).willReturn(result);
		KafkaAdmin admin = new KafkaAdmin(Map.of()) {

			@Override
			protected Admin createAdmin() {
				return mock;
			}

		};
		assertThat(admin.clusterId()).isEqualTo("null");
	}

	@Test
	@SuppressWarnings("unchecked")
	void clusterIdFailureIsNotRetriedWithinRetryInterval() throws Exception {
		AtomicInteger attempts = new AtomicInteger();
		AdminClient mock = mock(AdminClient.class);
		DescribeClusterResult result = mock(DescribeClusterResult.class);
		KafkaFuture<String> fut = mock(KafkaFuture.class);
		given(fut.get(30, TimeUnit.SECONDS)).willThrow(new TimeoutException("test"));
		given(result.clusterId()).willReturn(fut);
		given(mock.describeCluster()).willReturn(result);
		KafkaAdmin admin = new KafkaAdmin(Map.of()) {

			@Override
			protected Admin createAdmin() {
				attempts.incrementAndGet();
				return mock;
			}

		};
		assertThat(admin.clusterId()).isNull();
		assertThat(admin.clusterId()).isNull();
		assertThat(admin.clusterId()).isNull();
		assertThat(attempts.get()).isEqualTo(1);
	}

	@Test
	@SuppressWarnings("unchecked")
	void clusterIdIsFetchedAgainAfterRetryInterval() throws Exception {
		AtomicInteger attempts = new AtomicInteger();
		AdminClient mock = mock(AdminClient.class);
		DescribeClusterResult result = mock(DescribeClusterResult.class);
		KafkaFuture<String> fut = mock(KafkaFuture.class);
		given(fut.get(30, TimeUnit.SECONDS)).willThrow(new TimeoutException("test"))
				.willReturn("some-cluster");
		given(result.clusterId()).willReturn(fut);
		given(mock.describeCluster()).willReturn(result);
		KafkaAdmin admin = new KafkaAdmin(Map.of()) {

			@Override
			protected Admin createAdmin() {
				attempts.incrementAndGet();
				return mock;
			}

		};
		admin.setClusterIdRetryInterval(Duration.ZERO);
		assertThat(admin.clusterId()).isNull();
		assertThat(admin.clusterId()).isEqualTo("some-cluster");
		assertThat(attempts.get()).isEqualTo(2);
	}

	@Test
	void getAdminConfigWithNoClientId() {
		KafkaAdmin kafkaAdmin = new KafkaAdmin(Map.of());
		assertThat(kafkaAdmin.getAdminConfig()).isEmpty();
	}

	@Test
	void getAdminConfigWithExplicitClientId() {
		Map<String, Object> config = Map.of(AdminClientConfig.CLIENT_ID_CONFIG, "admin");
		KafkaAdmin kafkaAdmin = new KafkaAdmin(config);
		assertThat(kafkaAdmin.getAdminConfig()).containsExactlyInAnyOrderEntriesOf(config);
	}

	@Test
	void getAdminConfigWithApplicationNameAsClientId() {
		Map<String, Object> config = Map.of();
		KafkaAdmin kafkaAdmin = new KafkaAdmin(config);
		final Environment environment = mock(Environment.class);
		given(environment.getProperty("spring.application.name")).willReturn("appname");
		final ApplicationContext applicationContext = mock(ApplicationContext.class);
		given(applicationContext.getEnvironment()).willReturn(environment);
		kafkaAdmin.setApplicationContext(applicationContext);
		assertThat(kafkaAdmin.getAdminConfig()).containsOnly(Map.entry(AdminClientConfig.CLIENT_ID_CONFIG, "appname-admin-0"));
	}

	@Test
	void testDeleteTopics() {
		NewTopic testTopic1 = TopicBuilder.name("test-delete-1")
				.partitions(1)
				.replicas(1)
				.build();
		NewTopic testTopic2 = TopicBuilder.name("test-delete-2")
				.partitions(1)
				.replicas(1)
				.build();

		this.admin.createOrModifyTopics(testTopic1, testTopic2);

		await().atMost(10, TimeUnit.SECONDS).until(() -> {
			try {
				Map<String, TopicDescription> topics =
						this.admin.describeTopics("test-delete-1", "test-delete-2");
				return topics.size() == 2;
			}
			catch (Exception e) {
				return false;
			}
		});

		Map<String, TopicDescription> beforeDelete = this.admin.describeTopics("test-delete-1", "test-delete-2");
		assertThat(beforeDelete).hasSize(2);
		assertThat(beforeDelete).containsKeys("test-delete-1", "test-delete-2");

		this.admin.deleteTopics("test-delete-1", "test-delete-2");

		await().atMost(10, TimeUnit.SECONDS).until(() -> {
			try (AdminClient adminClient = AdminClient.create(this.admin.getConfigurationProperties())) {
				DescribeTopicsResult result = adminClient.describeTopics(Arrays.asList("test-delete-1", "test-delete-2"));
				try {
					result.allTopicNames().get(5, TimeUnit.SECONDS);
					return false;
				}
				catch (ExecutionException ex) {
					return ex.getCause() instanceof UnknownTopicOrPartitionException;
				}
			}
			catch (InterruptedException | TimeoutException e) {
				return false;
			}
		});
	}

	@Test
	void testDeleteNonExistentTopic() {
		assertThat(org.assertj.core.api.Assertions.catchThrowable(() ->
				this.admin.deleteTopics("non-existent-topic-12345")
		)).isInstanceOf(org.springframework.kafka.KafkaException.class);
	}

	@Test
	void testDeleteTopicsWithEmptyArray() {
		this.admin.deleteTopics();
	}

	@Test
	void mismatchedTopicConfigsAreAlteredInOneRequest() throws Exception {
		String topicName = "orders";
		ConfigResource resource = new ConfigResource(Type.TOPIC, topicName);
		Admin adminClient = mock();
		DescribeTopicsResult describeTopicsResult = mock();
		given(describeTopicsResult.topicNameValues()).willReturn(Map.of(topicName, KafkaFuture.completedFuture(
				new TopicDescription(topicName, false, List.of(new TopicPartitionInfo(0, null, List.of(), List.of()))))));
		given(adminClient.describeTopics(List.of(topicName))).willReturn(describeTopicsResult);
		DescribeConfigsResult describeConfigsResult = mock();
		given(describeConfigsResult.all()).willReturn(KafkaFuture.completedFuture(Map.of(resource,
				new org.apache.kafka.clients.admin.Config(List.of(
						new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, "1000"),
						new ConfigEntry(TopicConfig.RETENTION_BYTES_CONFIG, "1024"))))));
		given(adminClient.describeConfigs(List.of(resource))).willReturn(describeConfigsResult);
		AlterConfigsResult alterConfigsResult = mock();
		KafkaFuture<Void> alterFuture = mock();
		given(alterFuture.get(anyLong(), any())).willThrow(new ExecutionException(new PolicyViolationException("not allowed")));
		given(alterConfigsResult.all()).willReturn(alterFuture);
		given(adminClient.incrementalAlterConfigs(any())).willReturn(alterConfigsResult);
		KafkaAdmin kafkaAdmin = new KafkaAdmin(Map.of()) {

			@Override
			protected Admin createAdmin() {
				return adminClient;
			}

		};
		kafkaAdmin.setModifyTopicConfigs(true);
		NewTopic topic = TopicBuilder.name(topicName)
				.partitions(1)
				.config(TopicConfig.RETENTION_MS_CONFIG, "2000")
				.config(TopicConfig.RETENTION_BYTES_CONFIG, "2048")
				.build();

		assertThatExceptionOfType(KafkaException.class)
				.isThrownBy(() -> kafkaAdmin.createOrModifyTopics(topic))
				.withMessageContaining("Failed to alter topic configs")
				.withRootCauseInstanceOf(PolicyViolationException.class);

		ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.captor();
		verify(adminClient).incrementalAlterConfigs(captor.capture());
		assertThat(captor.getValue()).containsOnlyKeys(resource);
		assertThat(captor.getValue().get(resource))
				.extracting(op -> op.configEntry().name(), op -> op.configEntry().value())
				.containsExactlyInAnyOrder(
						tuple(TopicConfig.RETENTION_MS_CONFIG, "2000"),
						tuple(TopicConfig.RETENTION_BYTES_CONFIG, "2048"));
	}

	@Test
	void replicationFactorMismatchAltersPartitionReassignments() {
		Node broker0 = new Node(0, "host0", 9092);
		Node broker1 = new Node(1, "host1", 9092);
		Node broker2 = new Node(2, "host2", 9092);
		TopicDescription orders = new TopicDescription("orders", false,
				List.of(new TopicPartitionInfo(0, broker1, List.of(broker1), List.of(broker1))));
		TopicDescription payments = new TopicDescription("payments", false,
				List.of(new TopicPartitionInfo(0, broker2, List.of(broker0, broker1, broker2),
						List.of(broker0, broker1, broker2))));
		Admin adminClient = mock();
		DescribeTopicsResult describeTopicsResult = mock();
		given(describeTopicsResult.topicNameValues()).willReturn(Map.of(
				"orders", KafkaFuture.completedFuture(orders),
				"payments", KafkaFuture.completedFuture(payments)));
		given(describeTopicsResult.allTopicNames()).willReturn(KafkaFuture.completedFuture(
				Map.of("orders", orders, "payments", payments)));
		given(adminClient.describeTopics(any())).willReturn(describeTopicsResult);
		DescribeClusterResult describeClusterResult = mock();
		given(describeClusterResult.nodes())
				.willReturn(KafkaFuture.completedFuture(List.of(broker0, broker1, broker2)));
		given(adminClient.describeCluster()).willReturn(describeClusterResult);
		AlterPartitionReassignmentsResult alterResult = mock();
		given(alterResult.all()).willReturn(KafkaFuture.completedFuture(null));
		given(adminClient.alterPartitionReassignments(any())).willReturn(alterResult);
		KafkaAdmin kafkaAdmin = new KafkaAdmin(Map.of()) {

			@Override
			protected Admin createAdmin() {
				return adminClient;
			}

		};
		kafkaAdmin.setModifyTopicReplicationFactor(true);

		kafkaAdmin.createOrModifyTopics(
				TopicBuilder.name("orders").partitions(1).replicas(3).build(),
				TopicBuilder.name("payments").partitions(1).replicas(1).build());

		ArgumentCaptor<Map<TopicPartition, Optional<NewPartitionReassignment>>> captor = ArgumentCaptor.captor();
		verify(adminClient).alterPartitionReassignments(captor.capture());
		assertThat(captor.getValue()).hasSize(2);
		assertThat(captor.getValue().get(new TopicPartition("orders", 0)).orElseThrow().targetReplicas())
				.containsExactly(1, 0, 2);
		assertThat(captor.getValue().get(new TopicPartition("payments", 0)).orElseThrow().targetReplicas())
				.containsExactly(2);
	}

	@Configuration
	public static class Config {

		@Bean
		public EmbeddedKafkaBroker kafkaEmbedded() {
			return new EmbeddedKafkaKraftBroker(1, 1)
					.brokerProperty("default.replication.factor", 2);
		}

		@Bean
		public KafkaAdmin admin() {
			Map<String, Object> configs = new HashMap<>();
			KafkaAdmin admin = new KafkaAdmin(configs);
			admin.setBootstrapServersSupplier(() -> kafkaEmbedded().getBrokersAsString());
			admin.setCreateOrModifyTopic(nt -> !nt.name().equals("dontCreate"));
			return admin;
		}

		@Bean
		public AdminClient adminClient() {
			Map<String, Object> configs = new HashMap<>();
			configs.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, kafkaEmbedded().getBrokersAsString());
			return AdminClient.create(configs);
		}

		@Bean
		public NewTopic topic1() {
			return TopicBuilder.name("foo")
					.partitions(2)
					.replicas(1)
					.compact()
					.build();
		}

		@Bean
		public NewTopic topic2() {
			return TopicBuilder.name("bar")
					.replicasAssignments(Collections.singletonMap(0, Collections.singletonList(0)))
					.config(TopicConfig.COMPRESSION_TYPE_CONFIG, "zstd")
					.build();
		}

		@Bean
		public NewTopic topic3() {
			return TopicBuilder.name("baz")
					.assignReplicas(0, Arrays.asList(0, 1))
					.assignReplicas(1, Arrays.asList(1, 2))
					.assignReplicas(2, Arrays.asList(2, 0))
					.config(TopicConfig.COMPRESSION_TYPE_CONFIG, "zstd")
					.build();
		}

		@Bean
		public NewTopic mismatchconfig() {
			return TopicBuilder.name("mismatchconfig")
					.partitions(2)
					.replicas(1)
					.config("retention.bytes", "1024")
					.config("retention.ms", "1111")
					.build();
		}

		@Bean
		public NewTopic noConfigAddLater() {
			return TopicBuilder.name("noConfigAddLater")
					.partitions(2)
					.replicas(1)
					.build();
		}

		@Bean
		public NewTopics topics456() {
			return new NewTopics(
					TopicBuilder.name("optBoth")
							.replicas(1)  // Explicitly set to 1 replica
							.build(),
					TopicBuilder.name("optPart")
							.replicas(1)  // Already correct
							.build(),
					TopicBuilder.name("optRepl")
							.partitions(3)
							.replicas(1)  // Explicitly set to 1 replica
							.build());
		}

		@Bean
		NewTopic dontCreateThisOne() {
			return TopicBuilder.name("dontCreate").build();
		}

	}

}
