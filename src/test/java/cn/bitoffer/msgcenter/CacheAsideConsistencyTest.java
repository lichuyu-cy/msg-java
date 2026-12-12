package cn.bitoffer.msgcenter;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.mapper.GlobalQuotaMapper;
import cn.bitoffer.msgcenter.mapper.SourceQuotaMapper;
import cn.bitoffer.msgcenter.mapper.TemplateMapper;
import cn.bitoffer.msgcenter.model.GlobalQuotaModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.service.impl.QuotaServiceImpl;
import cn.bitoffer.msgcenter.service.impl.TemplateServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * 模板与配额 Cache-Aside（先更新 DB 再删缓存）及空值防穿透单元测试
 */
class CacheAsideConsistencyTest {

    private TemplateMapper templateMapper;
    private GlobalQuotaMapper globalQuotaMapper;
    private SourceQuotaMapper sourceQuotaMapper;
    private StringRedisTemplate stringRedisTemplate;
    private ValueOperations<String, String> valueOps;
    private TemplateServiceImpl templateService;
    private QuotaServiceImpl quotaService;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        templateMapper = mock(TemplateMapper.class);
        globalQuotaMapper = mock(GlobalQuotaMapper.class);
        sourceQuotaMapper = mock(SourceQuotaMapper.class);
        stringRedisTemplate = mock(StringRedisTemplate.class);
        valueOps = mock(ValueOperations.class);
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOps);

        SendMsgConf conf = new SendMsgConf();
        conf.setOpenCache(true);

        templateService = new TemplateServiceImpl();
        ReflectionTestUtils.setField(templateService, "templateMapper", templateMapper);
        ReflectionTestUtils.setField(templateService, "stringRedisTemplate", stringRedisTemplate);
        ReflectionTestUtils.setField(templateService, "sendMsgConf", conf);
        ReflectionTestUtils.setField(templateService, "snowflakeIdGenerator", new SnowflakeIdGenerator(1L));

        quotaService = new QuotaServiceImpl();
        ReflectionTestUtils.setField(quotaService, "globalQuotaMapper", globalQuotaMapper);
        ReflectionTestUtils.setField(quotaService, "sourceQuotaMapper", sourceQuotaMapper);
        ReflectionTestUtils.setField(quotaService, "stringRedisTemplate", stringRedisTemplate);
        ReflectionTestUtils.setField(quotaService, "sendMsgConf", conf);
    }

    @Test
    void testTemplateUpdateFollowsCacheAsideOrder() {
        TemplateModel tp = new TemplateModel();
        tp.setTemplateId("10086");
        tp.setContent("更新后的模板内容");

        templateService.UpdateTemplate(tp);

        // 严格验证 Cache-Aside 顺序：必须先更新 DB，再删缓存
        InOrder inOrder = inOrder(templateMapper, stringRedisTemplate);
        inOrder.verify(templateMapper).update(tp);
        inOrder.verify(stringRedisTemplate).delete(Constants.REDIS_KEY_TEMPLATE + "10086");
    }

    @Test
    void testTemplateNullAntiPenetration() {
        String key = Constants.REDIS_KEY_TEMPLATE + "not-exist";
        // 首次未命中缓存且 DB 无记录 -> 写入 __NULL__ 哨兵
        when(valueOps.get(key)).thenReturn(null, Constants.CACHE_NULL_SENTINEL);
        when(templateMapper.getTemplateById("not-exist")).thenReturn(null);

        assertNull(templateService.GetTemplateWithCache("not-exist"));
        verify(valueOps).set(eq(key), eq(Constants.CACHE_NULL_SENTINEL), any(Duration.class));

        // 第二次查询直接命中 __NULL__ 哨兵，不再穿透访问 DB
        assertNull(templateService.GetTemplateWithCache("not-exist"));
        verify(templateMapper, times(1)).getTemplateById("not-exist");
    }

    @Test
    void testGlobalQuotaUpsertFollowsCacheAsideOrder() {
        GlobalQuotaModel model = new GlobalQuotaModel();
        model.setChannel(2);
        model.setNum(500);
        model.setUnit(1000);

        quotaService.saveOrUpdateGlobalQuota(model);

        InOrder inOrder = inOrder(globalQuotaMapper, stringRedisTemplate);
        inOrder.verify(globalQuotaMapper).upsert(model);
        inOrder.verify(stringRedisTemplate).delete(Constants.REDIS_KEY_GLOBAL_QUOTA + "2");
    }
}
