package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.common.pool.MsgCenterAsyncPool;
import cn.bitoffer.msgcenter.consumer.KafkaMsgConsumer;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ChannelCircuitBreakException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.idempotent.MsgIdempotentService;
import cn.bitoffer.msgcenter.manager.DealMsgManager;
import cn.bitoffer.msgcenter.manager.DealMsgManagerImpl;
import cn.bitoffer.msgcenter.manager.SendMsgManager;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.DeadLetterMsgDTO;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.retry.RetryAndDlqCoordinator;
import cn.bitoffer.msgcenter.sentinel.ChannelSentinelExecutor;
import cn.bitoffer.msgcenter.sentinel.SentinelRuleConfig;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.tools.MsgRecordService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Kafka 批量手动提交 + CallerRunsPolicy 反压 + 双层幂等 + Sentinel 真实熔断 + 退避重试/DLQ 单元测试
 */
class KafkaBackpressureIdempotentSentinelTest {

    @Test
    void testBatchParallelConsumeCallerRunsBackpressureAndManualAckAfterAllDone() {
        // 构造极小有界线程池（core=1, max=1, queue=1, CallerRunsPolicy）验证队列满载时触发调用线程反压执行
        ThreadPoolExecutor tinyPool = MsgCenterAsyncPool.createBoundedIoExecutor("test-backpressure-", 1, 1, 1);
        String callerThreadName = Thread.currentThread().getName();
        AtomicBoolean callerExecutedTask = new AtomicBoolean(false);
        AtomicInteger completedCount = new AtomicInteger(0);

        DealMsgManager dealMsgManager = req -> {
            if (Thread.currentThread().getName().equals(callerThreadName)) {
                callerExecutedTask.set(true);
            }
            try {
                Thread.sleep(60);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            completedCount.incrementAndGet();
        };

        KafkaMsgConsumer consumer = new KafkaMsgConsumer();
        ReflectionTestUtils.setField(consumer, "dealMsgManager", dealMsgManager);
        ReflectionTestUtils.setField(consumer, "retryAndDlqCoordinator", mock(RetryAndDlqCoordinator.class));

        List<ConsumerRecord<String, String>> batch = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            SendMsgReq req = new SendMsgReq();
            req.setMsgID("msg_" + i);
            batch.add(new ConsumerRecord<>("high-topic", 0, i, "msg_" + i, JSONUtil.toJsonString(req)));
        }

        Acknowledgment ack = mock(Acknowledgment.class);
        doAnswer(invocation -> {
            // 验证 ack.acknowledge() 调用瞬间，本批次全部 5 条消息已 100% 处理完毕
            assertEquals(5, completedCount.get(), "必须在整批并行消息全部完成后才能手动提交 Offset");
            return null;
        }).when(ack).acknowledge();

        ReflectionTestUtils.invokeMethod(consumer, "handleBatch", batch, ack, "high-topic", tinyPool);

        verify(ack, times(1)).acknowledge();
        assertTrue(callerExecutedTask.get(), "有界队列满载时必须触发 CallerRunsPolicy 由 Kafka 拉取线程同步执行实现反压");
        tinyPool.shutdown();
    }

    @Test
    void testDoubleLayerIdempotencyPreventsDuplicatePush() {
        MsgIdempotentService idempotentService = mock(MsgIdempotentService.class);
        TemplateService templateService = mock(TemplateService.class);
        MsgRecordService msgRecordService = mock(MsgRecordService.class);
        MsgRecordMapper msgRecordMapper = mock(MsgRecordMapper.class);
        ChannelSentinelExecutor sentinelExecutor = mock(ChannelSentinelExecutor.class);
        MsgPushService smsService = mock(MsgPushService.class);

        DealMsgManagerImpl dealManager = new DealMsgManagerImpl();
        ReflectionTestUtils.setField(dealManager, "msgIdempotentService", idempotentService);
        ReflectionTestUtils.setField(dealManager, "templateService", templateService);
        ReflectionTestUtils.setField(dealManager, "msgRecordService", msgRecordService);
        ReflectionTestUtils.setField(dealManager, "msgRecordMapper", msgRecordMapper);
        ReflectionTestUtils.setField(dealManager, "channelSentinelExecutor", sentinelExecutor);
        ReflectionTestUtils.setField(dealManager, "SMSServiceImpl", smsService);
        DealMsgManagerImpl.channelStrategyMap.put(ChannelEnum.Channel_SMS.getChannel(), smsService);

        SendMsgReq req = new SendMsgReq();
        req.setMsgID("88888");
        req.setTemplateId("tpl_sms");
        req.setTo("13800138000");

        // 1) 命中 Redis 终态标记 -> 直接短路，不查 DB、不发短信
        when(idempotentService.isAlreadySucceeded("88888")).thenReturn(true);
        dealManager.DealOneMsg(req);
        verifyNoInteractions(msgRecordService, sentinelExecutor);

        // 2) 未命中终态标记，抢锁成功但 MySQL 状态机 CAS 失败（DB 已是 SUCCEED）-> 补写 Redis 终态并短路
        when(idempotentService.isAlreadySucceeded("88888")).thenReturn(false);
        when(idempotentService.tryAcquireProcessingLock(eq("88888"), anyString())).thenReturn(true);
        TemplateModel tp = new TemplateModel();
        tp.setChannel(ChannelEnum.Channel_SMS.getChannel());
        tp.setContent("验证码 1234");
        when(templateService.GetTemplateWithCache("tpl_sms")).thenReturn(tp);
        when(msgRecordService.tryInsertProcessingRecord(eq("88888"), eq(req), eq(tp))).thenReturn(false);
        when(msgRecordService.compareAndSetStatus(eq("88888"), anyList(), eq(MsgStatus.Processiong))).thenReturn(false);
        MsgRecordModel existing = new MsgRecordModel();
        existing.setMsgId("88888");
        existing.setStatus(MsgStatus.Succeed.getStatus());
        when(msgRecordMapper.getMsgById("88888")).thenReturn(existing);

        dealManager.DealOneMsg(req);

        verifyNoInteractions(sentinelExecutor);
        verify(idempotentService).markSucceeded("88888");
        verify(idempotentService).releaseProcessingLock(eq("88888"), anyString());
    }

    @Test
    void testSentinelRealExceptionRatioCircuitBreakerTriggersDegrade() {
        // 加载真实 Sentinel 规则：异常比例 > 0.4、最小请求数 5、熔断窗口 5s
        SentinelRuleConfig ruleConfig = new SentinelRuleConfig();
        ruleConfig.loadRules(2000, 0.5, 0.4, 5, 10000, 5, 500);

        ChannelSentinelExecutor executor = new ChannelSentinelExecutor();
        MsgPushService brokenSmsGateway = msg -> {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "模拟三方短信网关 502 故障");
        };

        ChannelMsgBase base = new ChannelMsgBase();
        base.setTo("13800138000");
        base.setContent("test");

        boolean circuitOpened = false;
        for (int i = 0; i < 12; i++) {
            try {
                executor.executeWithSentinel(ChannelEnum.Channel_SMS, brokenSmsGateway, base);
            } catch (ChannelCircuitBreakException cbEx) {
                circuitOpened = true;
                assertTrue(cbEx.isDegraded(), "连续异常超阈值后应触发 Sentinel DegradeException 熔断");
                break;
            } catch (BusinessException ignored) {
                // 前 5 次真实异常通过 Tracer.trace 累计进窗口
            }
        }
        assertTrue(circuitOpened, "Sentinel 异常比例熔断器应在达到阈值后打开熔断");
    }

    @Test
    void testTieredBackoffRetryAndDlqEscalation() {
        MsgRecordMapper recordMapper = mock(MsgRecordMapper.class);
        MsgRecordService recordService = mock(MsgRecordService.class);
        SendMsgManager sendMsgManager = mock(SendMsgManager.class);
        SendMsgConf conf = new SendMsgConf();
        conf.setMaxRetryCount(3);
        conf.setRetryBackoffSeconds("5,15,30");

        RetryAndDlqCoordinator coordinator = new RetryAndDlqCoordinator();
        ReflectionTestUtils.setField(coordinator, "msgRecordMapper", recordMapper);
        ReflectionTestUtils.setField(coordinator, "msgRecordService", recordService);
        ReflectionTestUtils.setField(coordinator, "sendMsgConf", conf);
        ReflectionTestUtils.setField(coordinator, "sendMsgManager", sendMsgManager);

        SendMsgReq req = new SendMsgReq();
        req.setMsgID("77777");
        req.setPriority(PriorityEnum.PRIORITY_HIGH.getPriorty());
        req.setTemplateId("tpl_1");
        req.setTo("13800138000");

        // 1) retryCount = 1 (< 3)：应进入第 2 次阶梯退避（15 秒延迟）并标记 PRIORITY_RETRY
        MsgRecordModel mrd1 = new MsgRecordModel();
        mrd1.setMsgId("77777");
        mrd1.setRetryCount(1);
        mrd1.setSourceId("auth-svc");
        mrd1.setChannel(2);
        when(recordMapper.getMsgById("77777")).thenReturn(mrd1);

        long beforeMs = System.currentTimeMillis();
        coordinator.handleConsumeFailure(req, new BusinessException(ErrorCode.PUSH_MSG_ERROR, "timeout"));

        verify(recordService).updateRetryCountAndStatus("77777", 2, MsgStatus.Retrying);
        ArgumentCaptor<SendMsgReq> timerCaptor = ArgumentCaptor.forClass(SendMsgReq.class);
        verify(sendMsgManager).SendToTimer(timerCaptor.capture());
        SendMsgReq scheduledRetry = timerCaptor.getValue();
        assertEquals(PriorityEnum.PRIORITY_RETRY.getPriorty(), scheduledRetry.getPriority());
        assertTrue(scheduledRetry.getSendTimestamp() >= beforeMs + 14_000L, "第 2 次重试应延迟约 15 秒");

        // 2) retryCount = 3 (>= maxRetryCount=3)：应收敛为 FAILED 并转入 DLQ 死信队列
        MsgRecordModel mrdMax = new MsgRecordModel();
        mrdMax.setMsgId("77777");
        mrdMax.setRetryCount(3);
        mrdMax.setSourceId("auth-svc");
        mrdMax.setChannel(2);
        when(recordMapper.getMsgById("77777")).thenReturn(mrdMax);

        coordinator.handleConsumeFailure(req, new BusinessException(ErrorCode.PUSH_MSG_ERROR, "still down"));

        verify(recordService).updateRetryCountAndStatus("77777", 3, MsgStatus.Failed);
        ArgumentCaptor<DeadLetterMsgDTO> dlqCaptor = ArgumentCaptor.forClass(DeadLetterMsgDTO.class);
        verify(sendMsgManager).SendToDlq(dlqCaptor.capture());
        assertEquals("77777", dlqCaptor.getValue().getMsgId());
        assertEquals(3, dlqCaptor.getValue().getRetryCount());
    }
}
