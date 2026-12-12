package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.TemplateModel;

import java.util.List;
import java.util.Map;

public interface TemplateService {

    String CreateTemplate(TemplateModel templateModel);

    void DeleteTemplate(String templateID);

    void UpdateTemplate(TemplateModel templateModel);

    TemplateModel GetTemplate(String templateID);

    TemplateModel GetTemplateWithCache(String templateID);

    List<TemplateModel> listTemplates(int limit);

    /** 审核通过并激活上线（Cache-Aside 同步失效缓存） */
    void approveTemplate(String templateId, String remark);

    /** 审核驳回 */
    void rejectTemplate(String templateId, String remark);

    /** 下线停用模板 */
    void offlineTemplate(String templateId, String remark);

    /** 在线渲染预览模板内容及所需变量清单 */
    Map<String, Object> previewTemplate(String templateId, Map<String, String> sampleData);

    /** 主动淘汰模板 L1 本地缓存与 L2 Redis 缓存 */
    void evictCache(String templateId);

    /** 仅淘汰模板进程内 L1 本地缓存（供故障演练注入脏缓存后立刻暴露 L2 Redis 脏值） */
    void evictLocalCacheOnly(String templateId);
}
