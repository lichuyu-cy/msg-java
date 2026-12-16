package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.common.security.OpsTokenInterceptor;
import cn.bitoffer.msgcenter.observability.OpsAuditService;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * T5 安全收口单元测试：
 * 1. 无令牌或错误令牌调用受控写接口必须被拒绝（401）
 * 2. 正确令牌放行受控写接口，只读 GET 接口不受阻断
 * 3. 生产配置（faultInjectionEnabled=false）下故障注入与评测重置接口一律 403 拒绝
 * 4. OpsAuditService 正确记录审计并对敏感字段脱敏
 */
class OpsSecurityAndAuditTest {

    @Test
    void testWriteOpsRejectedWithoutOrWithWrongTokenAndAllowedWithValidToken() throws Exception {
        OpsTokenInterceptor interceptor = new OpsTokenInterceptor();
        SendMsgConf conf = new SendMsgConf();
        conf.setOpsInternalToken("strong-ops-token-for-unit-test");
        conf.setOpsTokenAuthEnabled(true);
        conf.setFaultInjectionEnabled(true);
        ReflectionTestUtils.setField(interceptor, "sendMsgConf", conf);

        // 1. 无令牌调用 POST /msg/ops/route/switch -> 401
        MockHttpServletRequest noTokenReq = new MockHttpServletRequest("POST", "/msg/ops/route/switch");
        MockHttpServletResponse noTokenResp = new MockHttpServletResponse();
        assertFalse(interceptor.preHandle(noTokenReq, noTokenResp, new Object()));
        assertEquals(401, noTokenResp.getStatus());

        // 2. 错误令牌调用 POST /msg/dlq/replay -> 401
        MockHttpServletRequest badTokenReq = new MockHttpServletRequest("POST", "/msg/dlq/replay");
        badTokenReq.addHeader(OpsTokenInterceptor.OPS_TOKEN_HEADER, "wrong-token");
        MockHttpServletResponse badTokenResp = new MockHttpServletResponse();
        assertFalse(interceptor.preHandle(badTokenReq, badTokenResp, new Object()));
        assertEquals(401, badTokenResp.getStatus());

        // 3. 正确令牌调用 POST /msg/ops/route/switch -> 放行
        MockHttpServletRequest okReq = new MockHttpServletRequest("POST", "/msg/ops/route/switch");
        okReq.addHeader(OpsTokenInterceptor.OPS_TOKEN_HEADER, "strong-ops-token-for-unit-test");
        MockHttpServletResponse okResp = new MockHttpServletResponse();
        assertTrue(interceptor.preHandle(okReq, okResp, new Object()));

        // 4. 只读 GET /msg/ops/metrics/window 放行
        MockHttpServletRequest getReq = new MockHttpServletRequest("GET", "/msg/ops/metrics/window");
        MockHttpServletResponse getResp = new MockHttpServletResponse();
        assertTrue(interceptor.preHandle(getReq, getResp, new Object()));
    }

    @Test
    void testFaultInjectionDisabledInProductionConfig() throws Exception {
        OpsTokenInterceptor interceptor = new OpsTokenInterceptor();
        SendMsgConf conf = new SendMsgConf();
        conf.setOpsInternalToken("strong-ops-token-for-unit-test");
        conf.setOpsTokenAuthEnabled(true);
        conf.setFaultInjectionEnabled(false);
        ReflectionTestUtils.setField(interceptor, "sendMsgConf", conf);

        MockHttpServletRequest faultReq = new MockHttpServletRequest("POST", "/msg/ops/fault");
        faultReq.addHeader(OpsTokenInterceptor.OPS_TOKEN_HEADER, "strong-ops-token-for-unit-test");
        MockHttpServletResponse faultResp = new MockHttpServletResponse();
        assertFalse(interceptor.preHandle(faultReq, faultResp, new Object()));
        assertEquals(403, faultResp.getStatus(), "生产配置禁用故障注入接口必须返回 403");
    }

    @Test
    void testOpsAuditRecordsAndMasksSecrets() {
        OpsAuditService audit = new OpsAuditService();
        OpsAuditService.AuditRecord rec = audit.record(
                "agent-approved", "ROUTE_SWITCH", "LARK",
                "channel=LARK, token=abc123456", "PRIMARY", "BACKUP", "SUCCESS", null);
        assertTrue(rec.getId() > 0);
        assertFalse(rec.getParamsSummary().contains("abc123456"), "审计参数摘要不得明文记录敏感 token");

        List<OpsAuditService.AuditRecord> list = audit.listRecent(10);
        assertEquals(1, list.size());
        assertEquals("BACKUP", list.get(0).getAfterValue());
        assertNotNull(audit.findById(rec.getId()));
    }
}
