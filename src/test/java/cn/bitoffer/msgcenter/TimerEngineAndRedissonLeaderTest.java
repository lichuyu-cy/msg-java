package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.consumer.TimerMsgConsumer;
import cn.bitoffer.msgcenter.consumer.poll.TimerMsgResendPollTask;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.model.MsgQueueTimerModel;
import cn.bitoffer.msgcenter.redis.TimerMsgCache;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * 定时消息秒级索引归一化与 Redisson 无阻塞选主调度单元测试
 */
class TimerEngineAndRedissonLeaderTest {

    @Test
    void testTimestampNormalizationFixesUnitMismatch() {
        // 13 位毫秒与 10 位秒均应统一产出一致的秒级桶与毫秒时间
        assertEquals(1735689600L, TimerMsgCache.normalizeToEpochSecond(1735689600123L));
        assertEquals(1735689600L, TimerMsgCache.normalizeToEpochSecond(1735689600L));
        assertEquals(1735689600000L, TimerMsgCache.normalizeToEpochMillis(1735689600L));
        assertEquals(1735689600123L, TimerMsgCache.normalizeToEpochMillis(1735689600123L));
    }

    @Test
    void testRedissonStandbyDoesNotScanAndLeaderDispatchesBatch() throws Exception {
        MsgQueueTimerMapper timerMapper = mock(MsgQueueTimerMapper.class);
        TimerMsgCache timerMsgCache = mock(TimerMsgCache.class);
        TimerMsgResendPollTask resendPollTask = mock(TimerMsgResendPollTask.class);
        RedissonClient redissonClient = mock(RedissonClient.class);
        RLock leaderLock = mock(RLock.class);

        TimerMsgConsumer consumer = new TimerMsgConsumer();
        ReflectionTestUtils.setField(consumer, "msgQueueTimerMapper", timerMapper);
        ReflectionTestUtils.setField(consumer, "timerMsgCache", timerMsgCache);
        ReflectionTestUtils.setField(consumer, "timerMsgResendPollTask", resendPollTask);
        ReflectionTestUtils.setField(consumer, "redissonClient", redissonClient);
        ReflectionTestUtils.setField(consumer, "leaderLock", leaderLock);

        // 场景 1：作为备节点（抢锁失败），绝不扫 Redis 或 MySQL
        when(leaderLock.isHeldByCurrentThread()).thenReturn(false);
        when(leaderLock.tryLock(0, -1, TimeUnit.MILLISECONDS)).thenReturn(false);

        ReflectionTestUtils.invokeMethod(consumer, "tick");
        verifyNoInteractions(timerMsgCache, timerMapper, resendPollTask);

        // 场景 2：升级为 Leader（持有 Redisson 看门狗锁），弹出到期秒桶后安全 CAS 抢占并投递
        when(leaderLock.isHeldByCurrentThread()).thenReturn(true);
        when(timerMsgCache.popDueTimeBuckets(anyLong(), eq(64))).thenReturn(Collections.singletonList("1735689600"));

        MsgQueueTimerModel dueMsg = new MsgQueueTimerModel();
        dueMsg.setMsgId("90001");
        dueMsg.setReq("{\"msg_i_d\":\"90001\"}");
        when(timerMapper.getOnTimeMsgsList(eq(MsgStatus.Pending.getStatus()), anyLong(), eq(100)))
                .thenReturn(Collections.singletonList(dueMsg));
        when(timerMapper.batchCompareAndSetStatus(
                eq(Collections.singletonList("90001")),
                eq(MsgStatus.Pending.getStatus()),
                eq(MsgStatus.Processiong.getStatus())))
                .thenReturn(1);

        ReflectionTestUtils.invokeMethod(consumer, "tick");

        verify(timerMapper).batchCompareAndSetStatus(
                Collections.singletonList("90001"),
                MsgStatus.Pending.getStatus(),
                MsgStatus.Processiong.getStatus());
        verify(resendPollTask).asyncHandleMsg("{\"msg_i_d\":\"90001\"}");
    }
}
