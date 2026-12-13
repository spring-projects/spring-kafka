/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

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
 * @author 김 재욱
 */
final class AsyncAckWindow {

	private final int capacity;

	private final int pollSize;

	private final Map<TopicPartition, Map<Long, Ticket>> partitions = new HashMap<>();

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
		Assert.state(records.count() <= this.capacity - this.size, "Async ack window overflow");
		for (TopicPartition partition : records.partitions()) {
			Map<Long, Ticket> entries = this.partitions.computeIfAbsent(partition, key -> new LinkedHashMap<>());
			for (ConsumerRecord<?, ?> record : records.records(partition)) {
				Ticket ticket = new Ticket(record.leaderEpoch().orElse(null));
				Assert.state(entries.putIfAbsent(record.offset(), ticket) == null, "Unexpected redelivery before commit");
				this.size++;
			}
		}
	}

	Ticket ticket(ConsumerRecord<?, ?> record) {
		TopicPartition partition = new TopicPartition(record.topic(), record.partition());
		return Objects.requireNonNull(Objects.requireNonNull(this.partitions.get(partition)).get(record.offset()));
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
