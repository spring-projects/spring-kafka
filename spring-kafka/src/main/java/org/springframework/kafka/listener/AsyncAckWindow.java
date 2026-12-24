/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.ToLongFunction;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;

import org.springframework.util.Assert;

/**
 * Tracks delivered records until their contiguous acknowledged prefix is committed.
 * The consumer thread owns the maps. A listener thread only marks its own ticket.
 *
 * @author Jaewook Kim
 */
final class AsyncAckWindow {

	private final int capacity;

	private final int pollSize;

	private final Map<TopicPartition, NavigableMap<Long, Ticket>> partitions = new HashMap<>();

	private int size;

	AsyncAckWindow(int capacity, int pollSize) {
		Assert.state(pollSize > 0 && capacity >= pollSize,
				"asyncAcksMaxInFlight must be at least max.poll.records");
		this.capacity = capacity;
		this.pollSize = pollSize;
	}

	boolean canPoll() {
		return this.capacity - this.size >= this.pollSize;
	}

	void capture(ConsumerRecords<?, ?> records) {
		for (TopicPartition partition : records.partitions()) {
			NavigableMap<Long, Ticket> entries = this.partitions.computeIfAbsent(partition, key -> new TreeMap<>());
			for (ConsumerRecord<?, ?> record : records.records(partition)) {
				// A record at or before the last delivery is a new delivery after a seek.
				discardFrom(entries, record.offset());
				entries.put(record.offset(), new Ticket(record.leaderEpoch().orElse(null)));
				this.size++;
			}
		}
		Assert.state(this.size <= this.capacity, "Async ack window overflow");
	}

	/**
	 * Discard the deliveries that the consumer will fetch again because its position
	 * moved back, so that their acknowledgments cannot complete the new deliveries.
	 * @param position the current position of a partition.
	 */
	void rewind(ToLongFunction<TopicPartition> position) {
		this.partitions.entrySet().removeIf(entry -> {
			NavigableMap<Long, Ticket> entries = entry.getValue();
			if (!entries.isEmpty()) {
				long next = position.applyAsLong(entry.getKey());
				if (next <= entries.lastKey()) {
					discardFrom(entries, next);
				}
			}
			return entries.isEmpty();
		});
	}

	private void discardFrom(NavigableMap<Long, Ticket> entries, long offset) {
		Map<Long, Ticket> obsolete = entries.tailMap(offset, true);
		this.size -= obsolete.size();
		obsolete.clear();
	}

	@Nullable
	Ticket find(ConsumerRecord<?, ?> record) {
		Map<Long, Ticket> entries = this.partitions.get(new TopicPartition(record.topic(), record.partition()));
		return entries == null ? null : entries.get(record.offset());
	}

	Ticket ticket(ConsumerRecord<?, ?> record) {
		return Objects.requireNonNull(find(record));
	}

	Map<TopicPartition, OffsetAndMetadata> committable() {
		Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
		this.partitions.forEach((partition, entries) -> {
			Map.Entry<Long, Ticket> last = null;
			for (var entry : entries.entrySet()) {
				if (!entry.getValue().acknowledged) {
					break;
				}
				last = entry;
			}
			if (last != null) {
				commits.put(partition, new OffsetAndMetadata(last.getKey() + 1,
						Optional.ofNullable(last.getValue().leaderEpoch), ""));
			}
		});
		return commits;
	}

	void committed(Map<TopicPartition, OffsetAndMetadata> offsets) {
		offsets.forEach((partition, next) -> {
			Map<Long, Ticket> entries = this.partitions.get(partition);
			if (entries != null) {
				var iterator = entries.keySet().iterator();
				while (iterator.hasNext() && iterator.next() < next.offset()) {
					iterator.remove();
					this.size--;
				}
				if (entries.isEmpty()) {
					this.partitions.remove(partition);
				}
			}
		});
	}

	void discard(Collection<TopicPartition> partitionsToRemove) {
		for (TopicPartition partition : partitionsToRemove) {
			Map<Long, Ticket> entries = this.partitions.remove(partition);
			if (entries != null) {
				this.size -= entries.size();
			}
		}
	}

	static final class Ticket {

		private final @Nullable Integer leaderEpoch;

		private volatile boolean acknowledged;

		Ticket(@Nullable Integer leaderEpoch) {
			this.leaderEpoch = leaderEpoch;
		}

		synchronized boolean acknowledge() {
			if (this.acknowledged) {
				return false;
			}
			this.acknowledged = true;
			return true;
		}

	}

}
