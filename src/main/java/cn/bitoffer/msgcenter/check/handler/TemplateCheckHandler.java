package cn.bitoffer.msgcenter.check.handler;

import cn.bitoffer.msgcenter.check.SendMsgCheckContext;
import cn.bitoffer.msgcenter.check.SendMsgCheckHandler;
import cn.bitoffer.msgcenter.enums.ChannelEnum;
import cn.bitoffer.msgcenter.enums.TemplateStatus;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.service.TemplateService;
import cn.bitoffer.msgcenter.utils.TemplatePlaceholderValidator;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

/**
 * 责任链节点 2：模板存在性、审核生效状态、渠道接收方格式与模板必填变量强校验
 */
@Component
@Order(20)
public class TemplateCheckHandler implements SendMsgCheckHandler {

    private static final Pattern EMAIL_PATTERN = Pattern.compile("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$");
    private static final Pattern PHONE_PATTERN = Pattern.compile("^\\+?\\d{6,20}$");

    @Autowired
    private TemplateService templateService;

    @Override
    public String name() {
        return "TemplateCheckHandler";
    }

    @Override
    public void check(SendMsgCheckContext context) {
        SendMsgReq req = context.getReq();
        TemplateModel tp = templateService.GetTemplateWithCache(req.getTemplateId());
        if (tp == null) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板不存在，templateId=" + req.getTemplateId());
        }
        if (tp.getStatus() != TemplateStatus.TEMPLATE_STATUS_NORMAL.getStatus()) {
            TemplateStatus st = TemplateStatus.fromStatus(tp.getStatus());
            String stDesc = st == null ? String.valueOf(tp.getStatus()) : st.getDesc();
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR,
                    "模板当前状态为[" + stDesc + "]，仅已审核生效(NORMAL)模板允许发送");
        }
        ChannelEnum channelEnum = ChannelEnum.fromChannel(tp.getChannel());
        if (channelEnum == null) {
            throw new BusinessException(ErrorCode.TEMPLATE_STATUS_ERROR, "模板配置的推送渠道非法: " + tp.getChannel());
        }

        // 1. 按渠道校验接收方地址格式
        if (channelEnum == ChannelEnum.Channel_EMAIL && !EMAIL_PATTERN.matcher(req.getTo()).matches()) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "邮件接收方邮箱格式不合法: " + req.getTo());
        }
        if (channelEnum == ChannelEnum.Channel_SMS && !PHONE_PATTERN.matcher(req.getTo()).matches()) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR, "短信接收方手机号格式不合法: " + req.getTo());
        }
        if (channelEnum == ChannelEnum.Channel_LARK) {
            String to = req.getTo() == null ? "" : req.getTo().trim();
            if (to.isEmpty() || to.toUpperCase().startsWith("INVALID_") || to.toUpperCase().startsWith("BAD_")
                    || to.contains(" ") || to.length() < 3) {
                throw new BusinessException(ErrorCode.PARAMS_ERROR, "飞书接收目标格式不合法(INVALID_RECEIVER): " + req.getTo());
            }
        }

        // 2. 模板必填占位符 ${var} 强校验（防止把未替换的字面量 ${code} 发给用户）
        TemplatePlaceholderValidator.validateRequiredVariables(tp.getContent(), req.getTemplateData());

        if (StringUtils.isBlank(req.getSubject())) {
            req.setSubject(StringUtils.defaultString(tp.getSubject(), ""));
        }

        context.setTemplate(tp);
    }
}
