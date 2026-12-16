package cn.bitoffer.msgcenter.common.security;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.List;

/**
 * 运维写接口内部令牌鉴权与生产故障注入拦截器。
 * <p>
 * - 解决什么问题：封堵原 /msg/ops/** 写操作、故障注入、配额/黑名单/死信重放接口无鉴权裸奔的安全隐患。
 * - 为什么这样设计：对全部受控写操作校验 X-Ops-Token 并采用 MessageDigest.isEqual 常量时间比较防时序侧信道；对故障注入与评测重置接口额外校验 faultInjectionEnabled 环境开关，生产配置直接 403 拒绝。
 * - 代价是什么：调用方（agent-msg RestClient、控制台写操作、演示脚本）均需通过环境变量配置并携带一致的 OPS_INTERNAL_TOKEN。
 */
@Component
@Slf4j
public class OpsTokenInterceptor implements HandlerInterceptor {

    public static final String OPS_TOKEN_HEADER = "X-Ops-Token";

    private static final List<String> PROTECTED_WRITE_PREFIXES = Arrays.asList(
            "/msg/dlq/replay",
            "/msg/quota/",
            "/msg/blacklist/",
            "/msg/template/offline",
            "/msg/template/approve",
            "/msg/template/reject",
            "/msg/update_template",
            "/msg/del_template"
    );

    @Autowired
    private SendMsgConf sendMsgConf;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        String method = request.getMethod();
        if ("GET".equalsIgnoreCase(method) || "OPTIONS".equalsIgnoreCase(method) || "HEAD".equalsIgnoreCase(method)) {
            return true;
        }
        String uri = request.getRequestURI();
        if (StringUtils.isBlank(uri)) {
            return true;
        }

        // 1. 生产环境禁止故障注入与评测重置接口
        if (isFaultOrEvalEndpoint(uri) && !sendMsgConf.isFaultInjectionEnabled()) {
            writeJsonError(response, HttpServletResponse.SC_FORBIDDEN, 40301,
                    "当前环境已禁用故障注入/评测重置接口(fault-injection-enabled=false)");
            return false;
        }

        // 2. 仅对受控运维/配置写接口启用内部令牌校验（发送接口 /msg/send_msg、回执 /msg/receipt 等保持兼容）
        if (!requiresOpsToken(uri)) {
            return true;
        }

        if (!sendMsgConf.isOpsTokenAuthEnabled()) {
            return true;
        }

        String expected = sendMsgConf.getOpsInternalToken();
        if (StringUtils.isBlank(expected)) {
            log.warn("[OpsSecurity] 拒绝写操作 {}: 服务端未配置 OPS_INTERNAL_TOKEN", uri);
            writeJsonError(response, HttpServletResponse.SC_UNAUTHORIZED, 40101,
                    "服务端未配置 OPS_INTERNAL_TOKEN，受控写接口默认拒绝访问");
            return false;
        }

        String provided = request.getHeader(OPS_TOKEN_HEADER);
        if (StringUtils.isBlank(provided) || !constantTimeEquals(expected, provided)) {
            log.warn("[OpsSecurity] 内部令牌校验失败: method={}, uri={}, remote={}",
                    method, uri, request.getRemoteAddr());
            writeJsonError(response, HttpServletResponse.SC_UNAUTHORIZED, 40102,
                    "缺少或无效的内部运维令牌(X-Ops-Token)");
            return false;
        }
        return true;
    }

    private boolean isFaultOrEvalEndpoint(String uri) {
        return uri.startsWith("/msg/ops/fault") || uri.startsWith("/msg/ops/eval/");
    }

    private boolean requiresOpsToken(String uri) {
        if (uri.startsWith("/msg/ops/")) {
            return true;
        }
        for (String prefix : PROTECTED_WRITE_PREFIXES) {
            if (uri.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    public static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private void writeJsonError(HttpServletResponse response, int httpStatus, int code, String message) throws Exception {
        response.setStatus(httpStatus);
        response.setCharacterEncoding("UTF-8");
        response.setContentType("application/json;charset=UTF-8");
        String body = "{\"code\":" + code + ",\"message\":\"" + message.replace("\"", "'") + "\",\"data\":null}";
        response.getWriter().write(body);
    }
}
