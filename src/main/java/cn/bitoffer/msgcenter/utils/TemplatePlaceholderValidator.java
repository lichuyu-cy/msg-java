package cn.bitoffer.msgcenter.utils;

import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import org.apache.commons.lang3.StringUtils;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 模板占位符解析、强校验与渲染预览工具（防止漏传变量导致 ${code} 字面量直接发送给终端用户）
 */
public final class TemplatePlaceholderValidator {

    private static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([a-zA-Z0-9_.\\-]+)}");

    private TemplatePlaceholderValidator() {
    }

    /**
     * 提取模板内容中的所有占位符变量名（保持声明顺序且去重）
     */
    public static List<String> extractPlaceholders(String templateContent) {
        if (StringUtils.isBlank(templateContent)) {
            return Collections.emptyList();
        }
        Set<String> vars = new LinkedHashSet<>();
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(templateContent);
        while (matcher.find()) {
            vars.add(matcher.group(1));
        }
        return new ArrayList<>(vars);
    }

    /**
     * 强校验：若模板包含 ${var} 占位符，则 templateData 必须提供所有非空变量值
     */
    public static void validateRequiredVariables(String templateContent, Map<String, String> templateData) {
        List<String> required = extractPlaceholders(templateContent);
        if (required.isEmpty()) {
            return;
        }
        List<String> missing = new ArrayList<>();
        for (String varName : required) {
            if (templateData == null || !templateData.containsKey(varName) || StringUtils.isBlank(templateData.get(varName))) {
                missing.add(varName);
            }
        }
        if (!missing.isEmpty()) {
            throw new BusinessException(ErrorCode.PARAMS_ERROR,
                    "模板必填占位符变量缺失或为空: " + missing);
        }
    }

    /**
     * 渲染预览内容
     */
    public static String renderContent(String templateContent, Map<String, String> templateData) {
        if (templateContent == null || templateData == null || templateData.isEmpty()) {
            return StringUtils.defaultString(templateContent, "");
        }
        String rendered = templateContent;
        for (Map.Entry<String, String> entry : templateData.entrySet()) {
            if (entry.getKey() != null) {
                rendered = StringUtils.replace(rendered, "${" + entry.getKey() + "}",
                        StringUtils.defaultString(entry.getValue(), ""));
            }
        }
        return rendered;
    }
}
