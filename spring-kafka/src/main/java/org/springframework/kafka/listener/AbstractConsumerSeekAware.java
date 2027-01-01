/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;

/**
 * Manages the {@link ConsumerSeekAware.ConsumerSeekCallback} s for the listener. If the
 * listener subclasses this class, it can easily seek arbitrary topics/partitions without
 * having to keep track of the callbacks itself.
 *
 * @author Gary Russell
 * @author Borahm Lee
 * @author Yash Kadam
 * @author Minju Kim
 * @author Kanaiya Thacker
 *
 * @since 2.3
 *
 */
public abstract class AbstractConsumerSeekAware implements ConsumerSeekAware {

	private final Map<Thread, ConsumerSeekCallback> callbackForThread = new ConcurrentHashMap<>();

	private final Map<TopicPartition, List<ConsumerSeekCallback>> topicToCallbacks = new ConcurrentHashMap<>();

	private final Map<ConsumerSeekCallback, List<TopicPartition>> callbackToTopics = new ConcurrentHashMap<>();

	@Override
	public void registerSeekCallback(ConsumerSeekCallback callback) {
		this.callbackForThread.put(Thread.currentThread(), callback);
	}

	@Override
	public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
		ConsumerSeekCallback threadCallback = this.callbackForThread.get(Thread.currentThread());
		if (threadCallback != null) {
			assignments.keySet().forEach(tp -> {
				this.topicToCallbacks.compute(tp, (key, callbacks) -> {
					List<ConsumerSeekCallback> updated = callbacks == null ? new ArrayList<>() : callbacks;
					updated.add(threadCallback);
					return updated;
				});
				this.callbackToTopics.computeIfAbsent(threadCallback, key -> new LinkedList<>()).add(tp);
			});
		}
	}

	@Override
	public void onPartitionsRevoked(@Nullable Collection<TopicPartition> partitions) {
		ConsumerSeekCallback threadCallback = this.callbackForThread.get(Thread.currentThread());
		if (partitions != null && threadCallback != null) {
			partitions.forEach(tp -> {
				this.topicToCallbacks.computeIfPresent(tp, (key, callbacks) -> {
					callbacks.remove(threadCallback);
					return callbacks.isEmpty() ? null : callbacks;
				});
				this.callbackToTopics.computeIfPresent(threadCallback, (key, topics) -> {
					topics.remove(tp);
					return topics.isEmpty() ? null : topics;
				});
			});
		}
	}

	@Override
	public void unregisterSeekCallback() {
		ConsumerSeekCallback callback = this.callbackForThread.remove(Thread.currentThread());
		if (callback != null) {
			List<TopicPartition> topics = this.callbackToTopics.remove(callback);
			if (topics != null) {
				topics.forEach(topic -> this.topicToCallbacks.computeIfPresent(topic, (key, callbacks) -> {
					callbacks.remove(callback);
					return callbacks.isEmpty() ? null : callbacks;
				}));
			}
		}
	}

	/**
     * Return the callbacks for the specified topic/partition.
     * @param topicPartition the topic/partition.
     * @return the callbacks (or null if there is no assignment).
	 * @since 3.3
	 */
	@Nullable
	protected List<ConsumerSeekCallback> getSeekCallbacksFor(TopicPartition topicPartition) {
		return this.topicToCallbacks.get(topicPartition);
	}

	/**
	 * The map of callbacks for all currently assigned partitions.
	 * @return the map.
	 * @since 3.3
	*/
	protected Map<TopicPartition, List<ConsumerSeekCallback>> getTopicsAndCallbacks() {
		return Collections.unmodifiableMap(this.topicToCallbacks);
	}

	/**
	 * Return the currently registered callbacks and their associated {@link TopicPartition}(s).
	 * @return the map of callbacks and partitions.
	 * @since 2.6
	 */
	protected Map<ConsumerSeekCallback, List<TopicPartition>> getCallbacksAndTopics() {
		return Collections.unmodifiableMap(this.callbackToTopics);
	}

	/**
	 * Seek all assigned partitions to the beginning.
	 * @since 2.6
	 */
	public void seekToBeginning() {
		getCallbacksAndTopics().forEach(ConsumerSeekCallback::seekToBeginning);
	}

	/**
	 * Seek all assigned partitions to the end.
	 * @since 2.6
	 */
	public void seekToEnd() {
		getCallbacksAndTopics().forEach(ConsumerSeekCallback::seekToEnd);
	}

	/**
	 * Seek all assigned partitions to the offset represented by the timestamp.
	 * @param time the time to seek to.
	 * @since 2.6
	 */
	public void seekToTimestamp(long time) {
		getCallbacksAndTopics().forEach((cb, topics) -> cb.seekToTimestamp(topics, time));
	}

}
