package cn.bitoffer.msgcenter.msgpush.channel;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.msgpush.provider.PooledSmtpMailSender;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 邮件渠道推送服务：
 * 1. 基于 PooledSmtpMailSender 实现 SMTP 长连接复用池
 * 2. 支持主备多邮箱供应商容灾（主邮箱 519470148@qq.com 故障/注入异常时自动无缝切换至备用邮箱 3359658799@qq.com）
 */
@Service
@Slf4j
public class EmailServiceImpl implements MsgPushService {

    public static final String PROVIDER_PRIMARY = "EMAIL_QQ_PRIMARY";
    public static final String PROVIDER_BACKUP = "EMAIL_QQ_BACKUP";

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private ChannelFaultSimulator faultSimulator;

    @Autowired(required = false)
    private StringRedisTemplate stringRedisTemplate;

    private final List<PooledSmtpMailSender> senders = new ArrayList<>();

    @PostConstruct
    public void init() {
        int timeoutMs = Math.max(1000, sendMsgConf.getChannelTimeoutMs());
        PooledSmtpMailSender primary = new PooledSmtpMailSender(
                PROVIDER_PRIMARY,
                sendMsgConf.getEmailHost(),
                sendMsgConf.getEmailPort(),
                sendMsgConf.getEmailAccount(),
                sendMsgConf.getEmailAuthCode(),
                timeoutMs,
                4
        );
        if (primary.isConfigured()) {
            senders.add(primary);
        }

        PooledSmtpMailSender backup = new PooledSmtpMailSender(
                PROVIDER_BACKUP,
                sendMsgConf.getEmailBackupHost(),
                sendMsgConf.getEmailBackupPort(),
                sendMsgConf.getEmailBackupAccount(),
                sendMsgConf.getEmailBackupAuthCode(),
                timeoutMs,
                4
        );
        if (backup.isConfigured()) {
            senders.add(backup);
        }
        log.info("[EmailChannel] 已初始化 {} 个池化 SMTP 邮箱供应商: {}", senders.size(), getProviderStatus());
    }

    @PreDestroy
    public void destroy() {
        for (PooledSmtpMailSender sender : senders) {
            sender.shutdown();
        }
    }

    @Override
    public void pushMsg(ChannelMsgBase msgBase) {
        if (senders.isEmpty()) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "未配置任何可用邮箱 SMTP 供应商，请检查 .env 配置");
        }
        List<PooledSmtpMailSender> orderedSenders = resolveOrderedSenders();
        RuntimeException lastError = null;
        for (int i = 0; i < orderedSenders.size(); i++) {
            PooledSmtpMailSender sender = orderedSenders.get(i);
            try {
                faultSimulator.maybeInjectFault(sender.getProviderName());
                sender.send(msgBase);
                msgBase.setExecutedProvider(sender.getProviderName());
                return;
            } catch (RuntimeException ex) {
                lastError = ex;
                if (i < orderedSenders.size() - 1) {
                    log.warn("[EmailFailover] 首选邮箱供应商 {} 发送失败，立即自动容灾切换至备用供应商 {}: reason={}",
                            sender.getProviderName(), orderedSenders.get(i + 1).getProviderName(), ex.getMessage());
                } else {
                    log.error("[EmailFailover] 所有邮箱供应商均发送失败: msgId={}", msgBase.getMsgId(), ex);
                }
            }
        }
        throw lastError != null ? lastError : new BusinessException(ErrorCode.PUSH_MSG_ERROR, "邮件推送全部供应商失败");
    }

    private List<PooledSmtpMailSender> resolveOrderedSenders() {
        if (senders.size() <= 1 || stringRedisTemplate == null) {
            return senders;
        }
        try {
            String preferred = stringRedisTemplate.opsForValue().get(Constants.REDIS_KEY_PREFERRED_ROUTE + "EMAIL");
            if ("BACKUP".equalsIgnoreCase(preferred)) {
                List<PooledSmtpMailSender> reversed = new ArrayList<>(senders.size());
                for (int i = senders.size() - 1; i >= 0; i--) {
                    reversed.add(senders.get(i));
                }
                return reversed;
            }
        } catch (Exception e) {
            log.warn("[EmailRoute] 读取主备路由偏好失败，回退默认 PRIMARY: {}", e.getMessage());
        }
        return senders;
    }

    public List<Map<String, Object>> getProviderStatus() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (int i = 0; i < senders.size(); i++) {
            PooledSmtpMailSender s = senders.get(i);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("provider", s.getProviderName());
            m.put("role", i == 0 ? "PRIMARY" : "BACKUP");
            m.put("account", maskAccount(s.getAccount()));
            m.put("configured", s.isConfigured());
            list.add(m);
        }
        return list;
    }

    private String maskAccount(String acc) {
        if (acc == null || !acc.contains("@")) {
            return "***";
        }
        String[] parts = acc.split("@", 2);
        String prefix = parts[0].length() <= 3 ? parts[0] : parts[0].substring(0, 3) + "***";
        return prefix + "@" + parts[1];
    }
}
