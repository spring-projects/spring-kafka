/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * Tests for bounded cross-poll acknowledgments.
 *
 * @author Jaewook Kim
 */
class AsyncAckWindowTests {

	private static final TopicPartition FIRST = new TopicPartition("test", 0);

	private static final TopicPartition SECOND = new TopicPartition("test", 1);

	@Test
	void reserveAWholePollAndReleaseOnlyAConfirmedPrefix() {
		var window = new AsyncAckWindow(4, 2);
		var a = record(FIRST, 5);
		var b = new ConsumerRecord<>(FIRST.topic(), FIRST.partition(), 8L, 0L, TimestampType.NO_TIMESTAMP_TYPE,
				0, 0, "key", "value", new RecordHeaders(), Optional.of(17));
		var c = record(SECOND, 0);
		window.capture(new ConsumerRecords<>(Map.of(FIRST, List.of(a, b)), Map.of()));
		assertThat(window.canPoll()).isTrue();
		window.capture(new ConsumerRecords<>(Map.of(SECOND, List.of(c)), Map.of()));
		assertThat(window.ticket(b).acknowledge()).isTrue();
		assertThat(window.ticket(b).acknowledge()).isFalse();
		window.ticket(c).acknowledge();
		assertThat(window.committable()).containsOnlyKeys(SECOND);
		assertThat(window.canPoll()).isFalse();
		window.committed(window.committable());
		assertThat(window.canPoll()).isTrue();
		window.ticket(a).acknowledge();
		assertThat(window.committable().get(FIRST)).isEqualTo(new OffsetAndMetadata(9, Optional.of(17), ""));
		window.committed(Map.of(FIRST, new OffsetAndMetadata(6)));
		assertThat(window.committable().get(FIRST).offset()).isEqualTo(9);
		window.committed(window.committable());
		assertThat(window.committable()).isEmpty();
	}

	@Test
	void staleAcknowledgmentCannotCompleteRedeliveryAfterRevocation() {
		var window = new AsyncAckWindow(2, 1);
		var a = record(FIRST, 2);
		var b = record(SECOND, 7);
		window.capture(new ConsumerRecords<>(Map.of(FIRST, List.of(a)), Map.of()));
		window.capture(new ConsumerRecords<>(Map.of(SECOND, List.of(b)), Map.of()));
		var obsolete = window.ticket(a);
		window.ticket(b).acknowledge();
		window.discard(List.of(FIRST));
		window.capture(new ConsumerRecords<>(Map.of(FIRST, List.of(a)), Map.of()));
		obsolete.acknowledge();
		assertThat(window.committable()).containsOnlyKeys(SECOND);
		assertThat(window.canPoll()).isFalse();
		window.ticket(a).acknowledge();
		assertThat(window.committable()).containsOnlyKeys(FIRST, SECOND);
	}

	@Test
	void aConfirmedPrefixFreesSpaceWhileALaterGapRemains() {
		var window = new AsyncAckWindow(5, 1);
		var records = List.of(record(FIRST, 5), record(FIRST, 6), record(FIRST, 7),
				record(FIRST, 8), record(FIRST, 9));
		for (var record : records) {
			window.capture(new ConsumerRecords<>(Map.of(FIRST, List.of(record)), Map.of()));
		}
		window.ticket(records.get(4)).acknowledge();
		window.ticket(records.get(3)).acknowledge();
		window.ticket(records.get(0)).acknowledge();
		assertThat(window.committable().get(FIRST).offset()).isEqualTo(6);
		assertThat(window.canPoll()).isFalse();
		window.committed(window.committable());
		assertThat(window.canPoll()).isTrue();
		assertThat(window.committable()).isEmpty();
	}

	@Test
	void aSeekBackDiscardsTheDeliveriesThatWillBeFetchedAgain() {
		var window = new AsyncAckWindow(3, 3);
		var records = List.of(record(FIRST, 5), record(FIRST, 6), record(FIRST, 7));
		window.capture(new ConsumerRecords<>(Map.of(FIRST, records), Map.of()));
		var obsolete = window.ticket(records.get(1));
		assertThat(window.canPoll()).isFalse();
		window.rewind(partition -> 8);
		assertThat(window.canPoll()).isFalse();
		window.rewind(partition -> 6);
		assertThat(window.find(records.get(0))).isNotNull();
		assertThat(window.find(records.get(1))).isNull();
		assertThat(window.canPoll()).isFalse();
		window.ticket(records.get(0)).acknowledge();
		window.committed(window.committable());
		assertThat(window.canPoll()).isTrue();
		window.capture(new ConsumerRecords<>(Map.of(FIRST, records.subList(1, 3)), Map.of()));
		obsolete.acknowledge();
		assertThat(window.committable()).isEmpty();
		window.ticket(records.get(1)).acknowledge();
		assertThat(window.committable().get(FIRST).offset()).isEqualTo(7);
	}

	@Test
	void aRedeliveryReplacesTheEarlierDeliveryAndThoseAfterIt() {
		var window = new AsyncAckWindow(2, 2);
		var records = List.of(record(FIRST, 5), record(FIRST, 6));
		window.capture(new ConsumerRecords<>(Map.of(FIRST, records), Map.of()));
		var obsolete = window.ticket(records.get(0));
		window.ticket(records.get(1)).acknowledge();
		window.capture(new ConsumerRecords<>(Map.of(FIRST, records), Map.of()));
		obsolete.acknowledge();
		assertThat(window.committable()).isEmpty();
		window.ticket(records.get(0)).acknowledge();
		assertThat(window.committable().get(FIRST).offset()).isEqualTo(6);
	}

	@Test
	void rejectLimitsTooSmallForOnePoll() {
		assertThatIllegalStateException().isThrownBy(() -> new AsyncAckWindow(1, 2));
	}

	private ConsumerRecord<String, String> record(TopicPartition partition, long offset) {
		return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, "key", "value");
	}

}
