package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.callback.UpstreamCallbackService;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.msgpush.channel.LarkServiceImpl;
import cn.bitoffer.msgcenter.utils.TemplatePlaceholderValidator;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 生产级新增能力单元测试：模板变量强校验、飞书官方 HMAC 签名、上游回调 HMAC 签名
 */
class ProductionCapabilitiesTest {

    @Test
    void testTemplatePlaceholderExtractionValidationAndRender() {
        String content = "您好 ${user_name}，订单 ${order_id} 的验证码为 ${code}";
        List<String> vars = TemplatePlaceholderValidator.extractPlaceholders(content);
        assertEquals(Arrays.asList("user_name", "order_id", "code"), vars);

        // 缺少 code 变量时必须抛 BusinessException 拦截，防止把字面量 ${code} 发给用户
        Map<String, String> incomplete = new HashMap<>();
        incomplete.put("user_name", "李四");
        incomplete.put("order_id", "ORD001");
        assertThrows(BusinessException.class,
                () -> TemplatePlaceholderValidator.validateRequiredVariables(content, incomplete));

        // 补齐后校验通过并准确渲染
        incomplete.put("code", "9527");
        assertDoesNotThrow(() -> TemplatePlaceholderValidator.validateRequiredVariables(content, incomplete));
        assertEquals("您好 李四，订单 ORD001 的验证码为 9527",
                TemplatePlaceholderValidator.renderContent(content, incomplete));
    }

    @Test
    void testFeishuAndUpstreamCallbackHmacSignatures() throws Exception {
        String feishuSign = LarkServiceImpl.computeFeishuSign(1700000000L, "test_secret");
        assertNotNull(feishuSign);
        assertFalse(feishuSign.isBlank());
        assertEquals(feishuSign, LarkServiceImpl.computeFeishuSign(1700000000L, "test_secret"));

        String cbSign = UpstreamCallbackService.computeHmacSign("my_secret", "1700000000000", "{\"msgId\":\"1\"}");
        assertNotNull(cbSign);
        assertEquals(cbSign, UpstreamCallbackService.computeHmacSign("my_secret", "1700000000000", "{\"msgId\":\"1\"}"));
        assertNotEquals(cbSign, UpstreamCallbackService.computeHmacSign("wrong_secret", "1700000000000", "{\"msgId\":\"1\"}"));
    }
}
