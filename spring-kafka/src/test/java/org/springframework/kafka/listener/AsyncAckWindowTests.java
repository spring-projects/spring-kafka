/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package org.springframework.kafka.listener;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

/**
 * Tests for bounded cross-poll acknowledgments.
 *
 * @author 김 재욱
 */
class AsyncAckWindowTests {

	private static final TopicPartition FIRST = new TopicPartition("test", 0);

	private static final TopicPartition SECOND = new TopicPartition("test", 1);

	@Test
	void reserveAWholePollAndReleaseOnlyAConfirmedPrefix() {
		var window = new AsyncAckWindow(4, 2);
		var a = record(FIRST, 5);
		var b = record(FIRST, 8);
		var c = record(SECOND, 0);
		window.capture(new ConsumerRecords<>(Map.of(FIRST, List.of(a, b)), Map.of()));
		assertThat(window.canPoll()).isTrue();
		window.capture(new ConsumerRecords<>(Map.of(SECOND, List.of(c)), Map.of()));
		window.ticket(b).acknowledge();
		window.ticket(c).acknowledge();
		assertThat(window.committable()).containsOnlyKeys(SECOND);
		assertThat(window.canPoll()).isFalse();
		window.committed(window.committable());
		assertThat(window.canPoll()).isTrue();
		window.ticket(a).acknowledge();
		assertThat(window.committable().get(FIRST).offset()).isEqualTo(9);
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
	void rejectLimitsTooSmallForOnePoll() {
		assertThatIllegalStateException().isThrownBy(() -> new AsyncAckWindow(1, 2));
	}

	private ConsumerRecord<String, String> record(TopicPartition partition, long offset) {
		return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, "key", "value");
	}

}
