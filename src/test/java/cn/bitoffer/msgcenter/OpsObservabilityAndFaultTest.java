package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.check.SendMsgCheckChain;
import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.SendMsgCheckHandler;
import cn.bitoffer.msgcenter.common.pool.MsgCenterAsyncPool;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.observability.MsgMetricsCollector;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 增量能力单元测试：静默回执故障模拟、CountingCallerRunsPolicy 背压计数、60s 滑动窗口指标与责任链拦截计数
 */
class OpsObservabilityAndFaultTest {

    @Test
    void testFaultSimulatorSilentReceiptFlagsAndAutoRemove() {
        ChannelFaultSimulator simulator = new ChannelFaultSimulator();
        simulator.setRule("MOCK_SMS_PRIMARY", false, 0, true, false);
        ChannelFaultSimulator.FaultRule rule = simulator.getRule("MOCK_SMS_PRIMARY");
        assertNotNull(rule);
        assertTrue(rule.isDropReceipt());
        assertFalse(rule.isForceUndelivered());

        simulator.setRule("MOCK_SMS_PRIMARY", false, 0, false, true);
        assertTrue(simulator.getRule("MOCK_SMS_PRIMARY").isForceUndelivered());

        // 全部关闭时自动清理规则
        simulator.setRule("MOCK_SMS_PRIMARY", false, 0, false, false);
        assertNull(simulator.getRule("MOCK_SMS_PRIMARY"));
    }

    @Test
    void testCountingCallerRunsPolicyIncrementsCounterOnSaturation() {
        AtomicLong counter = new AtomicLong(0L);
        ThreadPoolExecutor pool = MsgCenterAsyncPool.createBoundedIoExecutor(
                "high", "test-cr-", 1, 1, 1, counter);
        try {
            for (int i = 0; i < 6; i++) {
                pool.execute(() -> {
                    try {
                        Thread.sleep(40);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            assertTrue(counter.get() > 0, "队列饱和时 CountingCallerRunsPolicy 必须递增背压计数");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testWindowMetricsAndCheckChainRejectionTracking() {
        MsgMetricsCollector collector = new MsgMetricsCollector();
        SendMsgCheckChain chain = new SendMsgCheckChain(Collections.singletonList(new SendMsgCheckHandler() {
            @Override
            public String name() {
                return "MockTemplateCheck";
            }

            @Override
            public void check(SendMsgCheckContext ctx) {
                throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板已下线");
            }
        }));
        ReflectionTestUtils.setField(chain, "metricsCollector", collector);

        TemplateModel tp = new TemplateModel();
        tp.setTemplateId("tpl_sms_bench");
        tp.setSourceId("bench-sms");

        for (int i = 0; i < 5; i++) {
            SendMsgReq req = new SendMsgReq();
            req.setTemplateId("tpl_sms_bench");
            SendMsgCheckContext ctx = new SendMsgCheckContext(req);
            ctx.setTemplate(tp);
            assertThrows(BusinessException.class, () -> chain.execute(ctx));
        }

        // 记录 5 次成功回执与 5 次未送达回执 -> windowReceiptRate 应为 0.5
        for (int i = 0; i < 5; i++) {
            collector.recordPushSuccess(ChannelEnum.Channel_SMS, "MOCK_SMS_PRIMARY", 120);
            collector.recordReceipt(ChannelEnum.Channel_SMS.getChannel(), true);
            collector.recordReceipt(ChannelEnum.Channel_SMS.getChannel(), false);
        }

        Map<String, Object> window = collector.buildWindowMetricsSnapshot(60);
        assertEquals(5L, window.get("windowCheckRejectedTotal"));
        Map<String, Object> channels = (Map<String, Object>) window.get("channels");
        Map<String, Object> sms = (Map<String, Object>) channels.get("SMS");
        assertEquals(5L, sms.get("windowSuccess"));
        assertEquals(0.5, sms.get("windowReceiptRate"));
        assertEquals(120L, sms.get("windowAvgLatencyMs"));
    }
}
