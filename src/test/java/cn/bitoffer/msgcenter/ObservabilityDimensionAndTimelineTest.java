package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.consumer.TimerMsgConsumer;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.mapper.MsgQueueTimerMapper;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.msgpush.channel.LarkServiceImpl;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.observability.DimensionMetricsTracker;
import cn.bitoffer.msgcenter.observability.ErrorCodeCatalog;
import cn.bitoffer.msgcenter.observability.MsgLifecycleRecorder;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * T4 单元测试：验证维度滑动窗口聚合与高基数截断、消息生命周期时间线容错、定时延迟统计、错误码映射及飞书主备路由切换。
 */
class ObservabilityDimensionAndTimelineTest {

    @Test
    @SuppressWarnings("unchecked")
    void testDimensionAggregationAndHighCardinalityTruncation() {
        DimensionMetricsTracker tracker = new DimensionMetricsTracker();
        // 业务方 A 传入无效目标导致失败，业务方 B 正常成功
        for (int i = 0; i < 12; i++) {
            tracker.recordCheckRejected("src_bad_caller", "tpl_lark_order", "HIGH", "LARK", "INVALID_RECEIVER");
        }
        for (int i = 0; i < 20; i++) {
            tracker.recordReceived("src_healthy", "tpl_lark_verify", "HIGH", "LARK");
            tracker.recordSuccess("src_healthy", "tpl_lark_verify", "HIGH", "LARK", 35L);
        }

        Map<String, Object> res = tracker.queryWindow(300, "source", 10);
        assertEquals("source", res.get("groupBy"));
        List<Map<String, Object>> groups = (List<Map<String, Object>>) res.get("groups");
        assertEquals(2, groups.size());
        // 按失败数降序排在第一位
        assertEquals("src_bad_caller", groups.get(0).get("key"));
        assertEquals(12L, groups.get(0).get("failed"));
        List<Map<String, Object>> errs = (List<Map<String, Object>>) groups.get(0).get("topErrorCodes");
        assertEquals("INVALID_RECEIVER", errs.get(0).get("errorCode"));

        // 注入 220 个不同 sourceId，验证高基数截断保护不 OOM 且标注 truncated=true
        for (int i = 0; i < 220; i++) {
            tracker.recordReceived("src_card_" + i, "tpl_x", "LOW", "LARK");
        }
        Map<String, Object> highCard = tracker.queryWindow(300, "source", 20);
        assertEquals(Boolean.TRUE, highCard.get("truncated"));
    }

    @Test
    void testLifecycleTimelineDoesNotBreakMainPathWhenDbFails() {
        MsgLifecycleRecorder recorder = new MsgLifecycleRecorder();
        JdbcTemplate failingJdbc = mock(JdbcTemplate.class);
        when(failingJdbc.update(anyString(), any(), any(), any(), any(), any()))
                .thenThrow(new RuntimeException("MySQL connection reset"));
        when(failingJdbc.query(anyString(), any(org.springframework.jdbc.core.RowMapper.class), any()))
                .thenThrow(new RuntimeException("MySQL connection reset"));
        ReflectionTestUtils.setField(recorder, "jdbcTemplate", failingJdbc);

        // 写库失败不应抛出异常，且内存兜底仍能返回完整时间线
        assertDoesNotThrow(() -> {
            recorder.record("msg_t4_001", MsgLifecycleRecorder.EVT_RECEIVED, "", "source=order");
            recorder.record("msg_t4_001", MsgLifecycleRecorder.EVT_ENQUEUED_KAFKA, "", "priority=HIGH");
            recorder.record("msg_t4_001", MsgLifecycleRecorder.EVT_SEND_FAILED, "PROVIDER_5XX", "503");
            recorder.record("msg_t4_001", MsgLifecycleRecorder.EVT_DLQ_MOVED, "PROVIDER_5XX", "max retries");
        });

        List<MsgLifecycleRecorder.LifecycleEvent> timeline = recorder.getTimeline("msg_t4_001");
        assertEquals(4, timeline.size());
        assertEquals(MsgLifecycleRecorder.EVT_RECEIVED, timeline.get(0).getEventType());
        assertEquals(MsgLifecycleRecorder.EVT_DLQ_MOVED, timeline.get(3).getEventType());
        assertEquals("PROVIDER_5XX", timeline.get(3).getErrorCode());
    }

    @Test
    void testTimerDelayStatsAndErrorCodeCatalog() {
        TimerMsgConsumer consumer = new TimerMsgConsumer();
        MsgQueueTimerMapper mapper = mock(MsgQueueTimerMapper.class);
        long now = System.currentTimeMillis();
        when(mapper.countDuePendingTimers(eq(MsgStatus.Pending.getStatus()), anyLong())).thenReturn(7L);
        when(mapper.findOldestDuePendingTimestamp(eq(MsgStatus.Pending.getStatus()), anyLong())).thenReturn(now - 35_000L);
        ReflectionTestUtils.setField(consumer, "msgQueueTimerMapper", mapper);
        ReflectionTestUtils.setField(consumer, "currentLeader", true);

        Map<String, Object> stats = consumer.getTimerDelayStats();
        assertEquals(7L, stats.get("duePendingCount"));
        assertTrue(((Long) stats.get("maxDelaySeconds")) >= 34L);
        assertEquals(Boolean.TRUE, stats.get("timerLeader"));

        ErrorCodeCatalog catalog = new ErrorCodeCatalog();
        String cls = catalog.classifyException(new BusinessException(ErrorCode.PARAMS_ERROR, "飞书接收目标格式不合法"), "TemplateCheckHandler");
        assertEquals("INVALID_RECEIVER", cls);
        Map<String, Object> lookup = catalog.lookup("INVALID_RECEIVER");
        assertEquals(Boolean.TRUE, lookup.get("found"));
        assertNotNull(lookup.get("deployVersion"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testLarkMockPrimaryBackupFailover() {
        LarkServiceImpl lark = new LarkServiceImpl();
        SendMsgConf conf = new SendMsgConf();
        conf.setLarkProviderMode("mock");
        ChannelFaultSimulator sim = new ChannelFaultSimulator();
        sim.setRule(LarkServiceImpl.PROVIDER_FEISHU_WEBHOOK, true, 0, false, false);

        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> ops = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.get(Constants.REDIS_KEY_PREFERRED_ROUTE + "LARK")).thenReturn("PRIMARY");

        ReflectionTestUtils.setField(lark, "sendMsgConf", conf);
        ReflectionTestUtils.setField(lark, "faultSimulator", sim);
        ReflectionTestUtils.setField(lark, "stringRedisTemplate", redis);

        ChannelMsgBase msg = new ChannelMsgBase();
        msg.setMsgId("msg_lark_1");
        msg.setTo("ou_valid_user");
        lark.pushMsg(msg);
        assertEquals(LarkServiceImpl.PROVIDER_FEISHU_BACKUP, msg.getExecutedProvider(),
                "飞书主通道故障时应自动容灾至 FEISHU_BOT_BACKUP");
    }
}
