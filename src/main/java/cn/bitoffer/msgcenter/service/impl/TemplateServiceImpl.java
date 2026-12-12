package cn.bitoffer.msgcenter.service.impl;

import cn.bitoffer.msgcenter.common.cache.LocalConfigCache;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.id.SnowflakeIdGenerator;
import cn.bitoffer.msgcenter.mapper.TemplateMapper;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.observability.ConfigChangelogRecorder;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import cn.bitoffer.msgcenter.utils.TemplatePlaceholderValidator;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 模板管理与审核流服务：
 * 1. 雪花算法生成 templateId
 * 2. 两级缓存读路径（5s 本地 L1 + Redis L2 Cache-Aside + 空值防穿透 + 随机抖动 TTL）
 * 3. 完整模板审核状态机（PENDING -> NORMAL / REJECTED / OFFLINE）与在线变量预览
 */
@Service
@Slf4j
public class TemplateServiceImpl implements TemplateService {

    private static final long BASE_CACHE_TTL_SECONDS = 300L;
    private static final long JITTER_TTL_SECONDS = 60L;
    private static final long NULL_CACHE_TTL_SECONDS = 60L;
    private static final long LOCAL_L1_TTL_MS = 5_000L;

    private final LocalConfigCache<TemplateModel> localCache = new LocalConfigCache<>(LOCAL_L1_TTL_MS, 2048);

    @Autowired
    private TemplateMapper templateMapper;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private SnowflakeIdGenerator snowflakeIdGenerator;

    @Autowired(required = false)
    private ConfigChangelogRecorder configChangelogRecorder;

    @Override
    public String CreateTemplate(TemplateModel templateModel) {
        if (templateModel == null || ChannelEnum.fromChannel(templateModel.getChannel()) == null) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "校验 channel 参数出错");
        }
        if (StringUtils.isBlank(templateModel.getName())
                || StringUtils.isBlank(templateModel.getSourceId())
                || StringUtils.isBlank(templateModel.getContent())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "模板名称、来源方 sourceId 与模板内容不能为空");
        }
        if (StringUtils.isBlank(templateModel.getSubject())) {
            templateModel.setSubject(templateModel.getName());
        }

        String templateId = snowflakeIdGenerator.nextIdStr();
        templateModel.setTemplateId(templateId);
        if (StringUtils.isBlank(templateModel.getRelTemplateId())) {
            templateModel.setRelTemplateId(snowflakeIdGenerator.nextIdStr());
        }
        // 新建模板默认进入待审核状态（PENDING=1），走审核流激活后方可下发
        if (templateModel.getStatus() == 0) {
            templateModel.setStatus(TemplateStatus.TEMPLATE_STATUS_PENDING.getStatus());
        }
        if (StringUtils.isBlank(templateModel.getAuditRemark())) {
            templateModel.setAuditRemark("待管理员审核");
        }

        templateMapper.save(templateModel);
        evictTemplateCache(templateId);
        return templateId;
    }

    @Override
    public void DeleteTemplate(String templateID) {
        if (StringUtils.isBlank(templateID)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "templateId 不能为空");
        }
        templateMapper.deleteById(templateID);
        evictTemplateCache(templateID);
    }

    @Override
    public void UpdateTemplate(TemplateModel templateModel) {
        if (templateModel == null || StringUtils.isBlank(templateModel.getTemplateId())) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "更新模板时 templateId 不能为空");
        }
        TemplateModel before = configChangelogRecorder != null ? templateMapper.getTemplateById(templateModel.getTemplateId()) : null;
        templateMapper.update(templateModel);
        evictTemplateCache(templateModel.getTemplateId());
        if (configChangelogRecorder != null) {
            configChangelogRecorder.record("TEMPLATE", templateModel.getTemplateId(), before, templateModel, "admin");
        }
    }

    @Override
    public TemplateModel GetTemplate(String templateID) {
        return templateMapper.getTemplateById(templateID);
    }

    @Override
    public List<TemplateModel> listTemplates(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return templateMapper.listAll(safeLimit);
    }

    @Override
    public void approveTemplate(String templateId, String remark) {
        changeAuditStatus(templateId, TemplateStatus.TEMPLATE_STATUS_NORMAL,
                StringUtils.defaultIfBlank(remark, "审核通过已上线"));
    }

    @Override
    public void rejectTemplate(String templateId, String remark) {
        changeAuditStatus(templateId, TemplateStatus.TEMPLATE_STATUS_REJECTED,
                StringUtils.defaultIfBlank(remark, "内容不符合规范，审核驳回"));
    }

    @Override
    public void offlineTemplate(String templateId, String remark) {
        changeAuditStatus(templateId, TemplateStatus.TEMPLATE_STATUS_OFFLINE,
                StringUtils.defaultIfBlank(remark, "管理员已下线停用"));
    }

    private void changeAuditStatus(String templateId, TemplateStatus targetStatus, String remark) {
        if (StringUtils.isBlank(templateId)) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "templateId 不能为空");
        }
        TemplateModel before = configChangelogRecorder != null ? templateMapper.getTemplateById(templateId) : null;
        int rows = templateMapper.updateAuditStatus(templateId, targetStatus.getStatus(), remark);
        if (rows == 0) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不存在: " + templateId);
        }
        // Cache-Aside：先更 DB，再失效 L2 Redis 与本地 L1 缓存
        evictTemplateCache(templateId);
        if (configChangelogRecorder != null) {
            Map<String, Object> afterSummary = new LinkedHashMap<>();
            afterSummary.put("templateId", templateId);
            afterSummary.put("status", targetStatus.getStatus());
            afterSummary.put("statusDesc", targetStatus.getDesc());
            afterSummary.put("auditRemark", remark);
            configChangelogRecorder.record("TEMPLATE", templateId, before, afterSummary, "admin");
        }
        log.info("[TemplateAudit] 模板审核状态变更 templateId={}, status={}({}), remark={}",
                templateId, targetStatus.getStatus(), targetStatus.getDesc(), remark);
    }

    @Override
    public Map<String, Object> previewTemplate(String templateId, Map<String, String> sampleData) {
        TemplateModel tp = GetTemplateWithCache(templateId);
        if (tp == null) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不存在: " + templateId);
        }
        List<String> placeholders = TemplatePlaceholderValidator.extractPlaceholders(tp.getContent());
        String rendered = TemplatePlaceholderValidator.renderContent(tp.getContent(), sampleData);

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("templateId", tp.getTemplateId());
        resp.put("name", tp.getName());
        resp.put("channel", tp.getChannel());
        resp.put("status", tp.getStatus());
        resp.put("requiredVariables", placeholders);
        resp.put("rawContent", tp.getContent());
        resp.put("renderedPreview", rendered);
        return resp;
    }

    @Override
    public TemplateModel GetTemplateWithCache(String templateID) {
        if (StringUtils.isBlank(templateID)) {
            return null;
        }
        if (!sendMsgConf.isOpenCache()) {
            return templateMapper.getTemplateById(templateID);
        }

        LocalConfigCache.CacheLookup<TemplateModel> l1 = localCache.get(templateID);
        if (l1.isHit()) {
            return l1.getValue();
        }

        String templateCacheKey = Constants.REDIS_KEY_TEMPLATE + templateID;
        String cacheTp = stringRedisTemplate.opsForValue().get(templateCacheKey);
        if (Constants.CACHE_NULL_SENTINEL.equals(cacheTp)) {
            localCache.put(templateID, null);
            return null;
        }
        if (StringUtils.isNotBlank(cacheTp)) {
            TemplateModel tp = JSONUtil.parseObject(cacheTp, TemplateModel.class);
            if (tp != null) {
                localCache.put(templateID, tp);
                return tp;
            }
        }

        TemplateModel tp = templateMapper.getTemplateById(templateID);
        if (tp != null) {
            long ttl = BASE_CACHE_TTL_SECONDS + ThreadLocalRandom.current().nextLong(0, JITTER_TTL_SECONDS);
            stringRedisTemplate.opsForValue().set(templateCacheKey, JSONUtil.toJsonString(tp), Duration.ofSeconds(ttl));
            localCache.put(templateID, tp);
        } else {
            stringRedisTemplate.opsForValue().set(templateCacheKey, Constants.CACHE_NULL_SENTINEL, Duration.ofSeconds(NULL_CACHE_TTL_SECONDS));
            localCache.put(templateID, null);
        }
        return tp;
    }

    @Override
    public void evictCache(String templateId) {
        if (StringUtils.isNotBlank(templateId)) {
            evictTemplateCache(templateId);
        }
    }

    @Override
    public void evictLocalCacheOnly(String templateId) {
        if (StringUtils.isNotBlank(templateId)) {
            localCache.evict(templateId);
        }
    }

    private void evictTemplateCache(String templateID) {
        localCache.evict(templateID);
        if (sendMsgConf.isOpenCache()) {
            String key = Constants.REDIS_KEY_TEMPLATE + templateID;
            stringRedisTemplate.delete(key);
            log.info("[Cache-Aside] 已失效模板 L1/L2 缓存 key={}", key);
        }
    }
}
