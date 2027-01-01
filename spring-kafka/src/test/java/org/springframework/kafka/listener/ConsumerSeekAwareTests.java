/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * @author Gary Russell
 * @author Borahm Lee
 * @author Yash Kadam
 * @author Minju Kim
 * @author Kanaiya Thacker
 *
 * @since 2.6
 *
 */
public class ConsumerSeekAwareTests {

	@SuppressWarnings("unchecked")
	@Test
	void beginningEndAndBulkSeekToTimestamp() throws Exception {
		class CSA extends AbstractConsumerSeekAware {
		}

		AbstractConsumerSeekAware csa = new CSA();
		var exec1 = Executors.newSingleThreadExecutor();
		var exec2 = Executors.newSingleThreadExecutor();
		var cb1 = mock(ConsumerSeekCallback.class);
		var cb2  = mock(ConsumerSeekCallback.class);
		var first = new AtomicBoolean(true);
		var map1 = new LinkedHashMap<>(Map.of(new TopicPartition("foo", 0), 0L, new TopicPartition("foo", 1), 0L));
		var map2 = new LinkedHashMap<>(Map.of(new TopicPartition("foo", 2), 0L, new TopicPartition("foo", 3), 0L));
		var register = (Callable<Void>) () -> {
			if (first.getAndSet(false)) {
				csa.registerSeekCallback(cb1);
				csa.onPartitionsAssigned(map1, null);
			}
			else {
				csa.registerSeekCallback(cb2);
				csa.onPartitionsAssigned(map2, null);
			}
			return null;
		};
		exec1.submit(register).get();
		exec2.submit(register).get();
		csa.seekToBeginning();
		verify(cb1).seekToBeginning(new LinkedList<>(map1.keySet()));
		verify(cb2).seekToBeginning(new LinkedList<>(map2.keySet()));
		csa.seekToEnd();
		verify(cb1).seekToEnd(new LinkedList<>(map1.keySet()));
		verify(cb2).seekToEnd(new LinkedList<>(map2.keySet()));
		csa.seekToTimestamp(42L);
		verify(cb1).seekToTimestamp(new LinkedList<>(map1.keySet()), 42L);
		verify(cb2).seekToTimestamp(new LinkedList<>(map2.keySet()), 42L);
		var revoke1 = (Callable<Void>) () -> {
			if (!first.getAndSet(true)) {
				csa.onPartitionsRevoked(Collections.singletonList(map1.keySet().iterator().next()));
			}
			else {
				csa.onPartitionsRevoked(Collections.singletonList(map2.keySet().iterator().next()));
			}
			return null;
		};
		exec1.submit(revoke1).get();
		exec2.submit(revoke1).get();
		map1.remove(map1.keySet().iterator().next());
		map2.remove(map2.keySet().iterator().next());
		csa.seekToTimestamp(43L);
		verify(cb1).seekToTimestamp(new LinkedList<>(map1.keySet()), 43L);
		verify(cb2).seekToTimestamp(new LinkedList<>(map2.keySet()), 43L);
		var revoke2 = (Callable<Void>) () -> {
			if (first.getAndSet(false)) {
				csa.onPartitionsRevoked(Collections.singletonList(map1.keySet().iterator().next()));
			}
			else {
				csa.onPartitionsRevoked(Collections.singletonList(map2.keySet().iterator().next()));
			}
			return null;
		};
		exec1.submit(revoke2).get();
		exec2.submit(revoke2).get();
		assertThat(KafkaTestUtils.getPropertyValue(csa, "topicToCallbacks", Map.class)).isEmpty();
		assertThat(KafkaTestUtils.getPropertyValue(csa, "callbackToTopics", Map.class)).isEmpty();
		var checkTL = (Callable<Void>) () -> {
			csa.unregisterSeekCallback();
			assertThat(KafkaTestUtils.getPropertyValue(csa, "callbackForThread", Map.class).get(Thread.currentThread()))
					.isNull();
			return null;
		};
		exec1.submit(checkTL).get();
		exec2.submit(checkTL).get();
		exec1.shutdown();
		exec2.shutdown();
	}

	@SuppressWarnings("unchecked")
	@Test
	void unregisterSeekCallbackRemovesOnlyThisCallbackMappings() throws Exception {
		class CSA extends AbstractConsumerSeekAware {
		}

		AbstractConsumerSeekAware csa = new CSA();
		var exec1 = Executors.newSingleThreadExecutor();
		var exec2 = Executors.newSingleThreadExecutor();
		ConsumerSeekCallback cb1 = mock();
		ConsumerSeekCallback cb2 = mock();
		var tp = new TopicPartition("topic", 0);
		var map = new LinkedHashMap<>(Map.of(tp, 0L));

		try {
			exec1.submit(() -> {
				csa.registerSeekCallback(cb1);
				csa.onPartitionsAssigned(map, cb1);
			}).get();
			exec2.submit(() -> {
				csa.registerSeekCallback(cb2);
				csa.onPartitionsAssigned(map, cb2);
			}).get();
			exec1.submit(() -> {
				csa.onPartitionsRevoked(Collections.emptyList());
				csa.unregisterSeekCallback();
			}).get();

			Map<TopicPartition, List<ConsumerSeekCallback>> topicToCallbacks =
					KafkaTestUtils.getPropertyValue(csa, "topicToCallbacks", Map.class);
			Map<ConsumerSeekCallback, List<TopicPartition>> callbackToTopics =
					KafkaTestUtils.getPropertyValue(csa, "callbackToTopics", Map.class);

			assertThat(topicToCallbacks).containsOnlyKeys(tp);
			assertThat(topicToCallbacks.get(tp)).containsExactly(cb2);
			assertThat(callbackToTopics).containsOnlyKeys(cb2);
			assertThat(callbackToTopics.get(cb2)).containsExactly(tp);

			exec2.submit(() -> {
				csa.onPartitionsRevoked(Collections.emptyList());
				csa.unregisterSeekCallback();
			}).get();

			assertThat(topicToCallbacks).isEmpty();
			assertThat(callbackToTopics).isEmpty();
		}
		finally {
			exec1.shutdown();
			exec2.shutdown();
		}
	}

	@SuppressWarnings("unchecked")
	@Test
	void onPartitionsRevokedRemovesOnlyThisCallbackMappings() throws Exception {
		class CSA extends AbstractConsumerSeekAware {
		}

		AbstractConsumerSeekAware csa = new CSA();
		var exec1 = Executors.newSingleThreadExecutor();
		var exec2 = Executors.newSingleThreadExecutor();
		ConsumerSeekCallback cb1 = mock();
		ConsumerSeekCallback cb2 = mock();
		var tp = new TopicPartition("topic", 0);
		var map = new LinkedHashMap<>(Map.of(tp, 0L));

		try {
			exec1.submit(() -> {
				csa.registerSeekCallback(cb1);
				csa.onPartitionsAssigned(map, cb1);
			}).get();
			exec2.submit(() -> {
				csa.registerSeekCallback(cb2);
				csa.onPartitionsAssigned(map, cb2);
			}).get();
			exec1.submit(() -> csa.onPartitionsRevoked(List.of(tp))).get();

			Map<TopicPartition, List<ConsumerSeekCallback>> topicToCallbacks =
					KafkaTestUtils.getPropertyValue(csa, "topicToCallbacks", Map.class);
			Map<ConsumerSeekCallback, List<TopicPartition>> callbackToTopics =
					KafkaTestUtils.getPropertyValue(csa, "callbackToTopics", Map.class);

			assertThat(topicToCallbacks).containsOnlyKeys(tp);
			assertThat(topicToCallbacks.get(tp)).containsExactly(cb2);
			assertThat(callbackToTopics).containsOnlyKeys(cb2);
			assertThat(callbackToTopics.get(cb2)).containsExactly(tp);
			csa.seekToBeginning();
			verify(cb2).seekToBeginning(List.of(tp));
			verify(cb1, never()).seekToBeginning(any());

			exec2.submit(() -> csa.onPartitionsRevoked(List.of(tp))).get();

			assertThat(topicToCallbacks).isEmpty();
			assertThat(callbackToTopics).isEmpty();
		}
		finally {
			exec1.shutdown();
			exec2.shutdown();
		}
	}

	@Test
	void assignmentDuringUnregisterOfSamePartitionIsKept() throws Exception {
		assertCallbackSurvivesConcurrentUnregister(true);
	}

	@Test
	void unregisterDuringAssignmentOfSamePartitionKeepsNewCallback() throws Exception {
		assertCallbackSurvivesConcurrentUnregister(false);
	}

	/*
	 * Two consumers of one listener use the same partition. The list of callbacks is replaced by one that
	 * runs the other consumer's operation at the moment it could interfere.
	 */
	@SuppressWarnings("unchecked")
	private void assertCallbackSurvivesConcurrentUnregister(boolean assignWhileUnregistering) throws Exception {
		class CSA extends AbstractConsumerSeekAware {
		}

		CSA csa = new CSA();
		TopicPartition partition = new TopicPartition("foo", 0);
		ConsumerSeekCallback stopping = mock(ConsumerSeekCallback.class);
		ConsumerSeekCallback starting = mock(ConsumerSeekCallback.class);
		var stoppingThread = Executors.newSingleThreadExecutor();
		var startingThread = Executors.newSingleThreadExecutor();
		stoppingThread.submit(() -> {
			csa.registerSeekCallback(stopping);
			csa.onPartitionsAssigned(Map.of(partition, 0L), stopping);
		}).get();
		startingThread.submit(() -> csa.registerSeekCallback(starting)).get();
		Runnable assign = () -> csa.onPartitionsAssigned(Map.of(partition, 0L), starting);
		Runnable unregister = csa::unregisterSeekCallback;
		AtomicReference<Future<?>> other = new AtomicReference<>();

		var map = (Map<TopicPartition, List<ConsumerSeekCallback>>)
				ReflectionTestUtils.getField(csa, "topicToCallbacks");
		map.put(partition, new ArrayList<>(map.get(partition)) {

			@Override
			public boolean isEmpty() {
				boolean empty = super.isEmpty();
				if (assignWhileUnregistering && other.get() == null) {
					other.set(startingThread.submit(assign));
					waitBriefly(other.get());
				}
				return empty;
			}

			@Override
			public boolean add(ConsumerSeekCallback callback) {
				if (!assignWhileUnregistering && other.get() == null) {
					other.set(stoppingThread.submit(unregister));
					waitBriefly(other.get());
				}
				return super.add(callback);
			}

		});

		(assignWhileUnregistering ? stoppingThread : startingThread)
				.submit(assignWhileUnregistering ? unregister : assign).get(10, TimeUnit.SECONDS);
		other.get().get(10, TimeUnit.SECONDS);

		assertThat(csa.getSeekCallbacksFor(partition)).containsExactly(starting);
		stoppingThread.shutdown();
		startingThread.shutdown();
	}

	private static void waitBriefly(Future<?> future) {
		try {
			future.get(500, TimeUnit.MILLISECONDS);
		}
		catch (TimeoutException ex) {
			// expected when the other operation has to wait for this one
		}
		catch (Exception ex) {
			throw new IllegalStateException(ex);
		}
	}

}
