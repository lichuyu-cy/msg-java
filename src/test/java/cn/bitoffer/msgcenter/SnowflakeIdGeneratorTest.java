package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.id.RedisWorkerIdAllocator;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 分布式雪花算法与 Redis WorkerId 租约续期单元测试
 */
class SnowflakeIdGeneratorTest {

    @Test
    void testHighConcurrencyUniquenessAndMonotonicOrder() throws InterruptedException {
        SnowflakeIdGenerator generator = new SnowflakeIdGenerator(7L);
        int threads = 8;
        int perThread = 5000;
        Set<Long> idSet = Collections.newSetFromMap(new ConcurrentHashMap<>());
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                try {
                    long prev = -1L;
                    for (int j = 0; j < perThread; j++) {
                        long id = generator.nextId();
                        assertTrue(id > 0);
                        assertTrue(id > prev, "同一线程内雪花 ID 必须严格递增");
                        prev = id;
                        idSet.add(id);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
        pool.shutdown();

        assertEquals(threads * perThread, idSet.size(), "40000 次并发生成不得出现任何重复 ID");
    }

    @Test
    void testClockBackwardThrowsException() {
        AtomicLong fakeClock = new AtomicLong(System.currentTimeMillis());
        SnowflakeIdGenerator generator = new SnowflakeIdGenerator(1L) {
            @Override
            protected long currentTimeMillis() {
                return fakeClock.get();
            }
        };

        long first = generator.nextId();
        assertTrue(first > 0);

        // 模拟时钟大幅回拨 50ms（超过 5ms 容忍阈值）
        fakeClock.addAndGet(-50L);
        assertThrows(IllegalStateException.class, generator::nextId);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testRedisWorkerIdAllocateAndLeaseLossReallocation() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        SendMsgConf conf = new SendMsgConf();
        conf.setSnowflakeLeaseMs(90000L);
        conf.setSnowflakeRenewIntervalMs(30000L);

        // 1) 首次抢占返回 workerId=12；2) 续期返回 0（模拟租约丢失）；3) 重新抢占返回 workerId=13
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any()))
                .thenReturn(12L, 13L);
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any()))
                .thenReturn(0L);

        RedisWorkerIdAllocator allocator = new RedisWorkerIdAllocator(redisTemplate, conf);
        SnowflakeIdGenerator generator = new SnowflakeIdGenerator(allocator);
        generator.init();

        assertEquals(12L, generator.getWorkerId());

        // 触发一次续期检查，检测到锁丢失后应自动重抢并热更新为 13
        allocator.renewLeaseSafely();
        assertEquals(13L, generator.getWorkerId());

        allocator.releaseOnShutdown();
    }
}
