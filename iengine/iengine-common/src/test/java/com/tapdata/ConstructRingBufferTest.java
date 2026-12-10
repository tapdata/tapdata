package com.tapdata;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.tapdata.constant.HazelcastUtil;
import com.tapdata.entity.hazelcast.HZLoggingType;
import io.tapdata.construct.ConstructIterator;
import io.tapdata.construct.HazelcastConstruct;
import io.tapdata.construct.constructImpl.ConstructRingBuffer;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.bson.Document;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

/**
 * @author samuel
 * @Description
 * @create 2022-02-18 20:48
 **/
public class ConstructRingBufferTest {

	private static Config config;
	private static HazelcastInstance hazelcastInstance;
	private static HazelcastConstruct<Document> hazelcastConstruct;

	@Before
	public void init() {
		String instanceName = "unit-test-" + System.currentTimeMillis();
		config = HazelcastUtil.getConfig(instanceName, HZLoggingType.NONE);
		hazelcastInstance = Hazelcast.newHazelcastInstance(config);
		hazelcastConstruct = new ConstructRingBuffer<>(hazelcastInstance, "unit-test-ringbuffer");
	}

	@After
	public void after() throws Exception {
		if (hazelcastConstruct != null) {
			hazelcastConstruct.destroy();
		}
		if (hazelcastInstance != null) {
			hazelcastInstance.shutdown();
		}
	}

	@Test
	public void testInsert() throws Exception {
		int num = 100;
		for (int i = 0; i < num; i++) {
			hazelcastConstruct.insert(mockDocument());
		}
		long headSequence = ((ConstructRingBuffer) hazelcastConstruct).getRingbuffer().headSequence();
		long tailSequence = ((ConstructRingBuffer<Document>) hazelcastConstruct).getRingbuffer().tailSequence();
		Assert.assertEquals(tailSequence - headSequence + 1, num);
	}

	@Test
	public void testFindNext() throws Exception {
		int num = 100;
		for (int i = 0; i < num; i++) {
			hazelcastConstruct.insert(mockDocument());
		}
		ConstructIterator<Document> documentConstructIterator = hazelcastConstruct.find(new HashMap<String, Object>() {{
			put(ConstructRingBuffer.SEQUENCE_KEY, 0);
		}});
		List<Document> list = new ArrayList<>();
		while (documentConstructIterator.hasNext()) {
			Document row = documentConstructIterator.next();
			list.add(row);
		}
		Assert.assertEquals(num, list.size());
		Assert.assertEquals(num, documentConstructIterator.getSequence());
	}

	@Test
	public void testFindPeek() throws Exception {
		int num = 5;
		for (int i = 0; i < num; i++) {
			hazelcastConstruct.insert(mockDocument());
		}
		ConstructIterator<Document> iterator = hazelcastConstruct.find();
		Document row = null;
		if (iterator.hasNext()) {
			row = iterator.peek();
		}
		Assert.assertTrue(row != null);
		Assert.assertEquals(0, iterator.getSequence());
	}

	@Test
	@SuppressWarnings("unchecked")
	public void testInterruptedPeekRestoresFlagAndNextDoesNotAdvanceSequence() throws Exception {
		com.hazelcast.ringbuffer.Ringbuffer<Document> mockRb = org.mockito.Mockito.mock(com.hazelcast.ringbuffer.Ringbuffer.class);
		org.mockito.Mockito.when(mockRb.tailSequence()).thenReturn(10L);
		org.mockito.Mockito.when(mockRb.readOne(5L)).thenThrow(new InterruptedException("shutdown interrupt"));
		HazelcastInstance mockHz = org.mockito.Mockito.mock(HazelcastInstance.class);
		org.mockito.Mockito.when(mockHz.<Document>getRingbuffer("mock-rb")).thenReturn(mockRb);

		ConstructRingBuffer<Document> construct = new ConstructRingBuffer<>(mockHz, "mock-rb");
		ConstructIterator<Document> iterator = construct.find(new HashMap<String, Object>() {{
			put(ConstructRingBuffer.SEQUENCE_KEY, 5L);
		}});
		try {
			Assert.assertNull(iterator.tryNext());
			Assert.assertTrue("InterruptedException in peek() must restore thread interrupt status",
					Thread.currentThread().isInterrupted());
			Assert.assertEquals("Interrupted next() must not advance sequence and masquerade as TTL eviction",
					5L, iterator.getSequence());
		} finally {
			Thread.interrupted();
		}
	}

	private Document mockDocument() {
		return new Document("name", RandomStringUtils.randomAlphabetic(10))
				.append("insertTs", System.currentTimeMillis())
				.append("status", RandomUtils.nextInt(0, 3))
				.append("isActive", RandomUtils.nextBoolean());
	}
}
