package org.kairosdb.kafka.monitor;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestOffsetsTracker
{
	private static final Duration RETENTION = Duration.ofMinutes(1);

	private OffsetsTracker m_tracker;

	@BeforeEach
	public void setup()
	{
		MonitorConfig config = mock(MonitorConfig.class);
		when(config.getRateTrackerSize()).thenReturn(10);
		when(config.getTrackerRetention()).thenReturn(RETENTION);

		m_tracker = new OffsetsTracker(config);
	}

	private long expiredTime()
	{
		return System.currentTimeMillis() - RETENTION.multipliedBy(2).toMillis();
	}

	private long currentTime()
	{
		return System.currentTimeMillis();
	}

	@Test
	public void test_expiredGroupIsNotReported()
	{
		m_tracker.updateOffset(new Offset("deadGroup", "topic", 0, 100, expiredTime()));

		List<GroupStats> stats = m_tracker.copyOfCurrentStats();

		assertTrue(stats.isEmpty(), "Group whose offsets have all expired should not be reported");
	}

	@Test
	public void test_expiredGroupIsRemoved()
	{
		m_tracker.updateOffset(new Offset("deadGroup", "topic", 0, 100, expiredTime()));
		m_tracker.updateOffset(new Offset("liveGroup", "topic", 0, 100, currentTime()));

		m_tracker.copyOfCurrentStats();

		assertEquals(1, m_tracker.getTrackedGroupCount(), "Expired group should be removed from the tracker");
	}

	@Test
	public void test_untrackedTopicGroupIsRemoved()
	{
		m_tracker.updateOffset(new Offset("group", "topic", 0, 100, currentTime()));
		m_tracker.removeTrackedTopic("topic");

		List<GroupStats> stats = m_tracker.copyOfCurrentStats();

		assertTrue(stats.isEmpty());
		assertEquals(0, m_tracker.getTrackedGroupCount(), "Group for an untracked topic should be removed from the tracker");
	}

	@Test
	public void test_liveGroupIsReported()
	{
		m_tracker.updateOffset(new Offset("liveGroup", "topic", 0, 100, currentTime()));

		List<GroupStats> stats = m_tracker.copyOfCurrentStats();

		assertEquals(1, stats.size());
		assertEquals("liveGroup", stats.get(0).getGroupName());
		assertEquals(1, stats.get(0).getOffsetStats().size());
		assertEquals(1, m_tracker.getTrackedGroupCount());
	}
}
