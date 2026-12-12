package cn.bitoffer.msgcenter.msgpush.provider;

import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import lombok.extern.slf4j.Slf4j;

import javax.mail.*;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

/**
 * 带 SMTP 长连接复用的邮件发送器（解决每次发送重复 TLS 握手建连的性能瓶颈）
 */
@Slf4j
public class PooledSmtpMailSender {

    private final String providerName;
    private final String host;
    private final String port;
    private final String account;
    private final String authCode;
    private final Session session;
    private final BlockingQueue<Transport> transportPool;

    public PooledSmtpMailSender(String providerName, String host, String port,
                                String account, String authCode, int timeoutMs, int poolSize) {
        this.providerName = providerName;
        this.host = host;
        this.port = port;
        this.account = account;
        this.authCode = authCode;
        this.transportPool = new ArrayBlockingQueue<>(Math.max(2, poolSize));

        String timeoutStr = String.valueOf(Math.max(1000, timeoutMs));
        Properties props = new Properties();
        props.put("mail.smtp.host", host);
        props.put("mail.smtp.port", port);
        props.put("mail.smtp.auth", "true");
        if ("465".equals(port)) {
            props.put("mail.smtp.ssl.enable", "true");
        } else {
            props.put("mail.smtp.starttls.enable", "true");
        }
        props.put("mail.smtp.ssl.protocols", "TLSv1.2 TLSv1.3");
        props.put("mail.smtp.connectiontimeout", timeoutStr);
        props.put("mail.smtp.timeout", timeoutStr);
        props.put("mail.smtp.writetimeout", timeoutStr);

        this.session = Session.getInstance(props, new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(account, authCode);
            }
        });
    }

    public String getProviderName() {
        return providerName;
    }

    public String getAccount() {
        return account;
    }

    public boolean isConfigured() {
        return account != null && !account.isBlank() && authCode != null && !authCode.isBlank();
    }

    public void send(ChannelMsgBase msgBase) {
        if (!isConfigured()) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "邮箱供应商未配置凭证: " + providerName);
        }
        Transport transport = null;
        boolean healthy = false;
        try {
            MimeMessage message = new MimeMessage(session);
            message.setFrom(new InternetAddress(account));
            message.setRecipients(Message.RecipientType.TO, InternetAddress.parse(msgBase.getTo()));
            message.setSubject(msgBase.getSubject(), "UTF-8");
            message.setText(msgBase.getContent(), "UTF-8");
            message.saveChanges();

            transport = borrowTransport();
            transport.sendMessage(message, message.getAllRecipients());
            healthy = true;
            log.info("[Email:{}] 邮件发送成功(复用SMTP连接池): to={}, msgId={}", providerName, msgBase.getTo(), msgBase.getMsgId());
        } catch (Exception e) {
            closeQuietly(transport);
            transport = null;
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR,
                    "[" + providerName + "] SMTP发送失败: " + e.getMessage());
        } finally {
            if (transport != null) {
                if (healthy && transport.isConnected()) {
                    if (!transportPool.offer(transport)) {
                        closeQuietly(transport);
                    }
                } else {
                    closeQuietly(transport);
                }
            }
        }
    }

    private Transport borrowTransport() throws MessagingException {
        Transport t = transportPool.poll();
        if (t != null && t.isConnected()) {
            return t;
        }
        closeQuietly(t);
        Transport fresh = session.getTransport("smtp");
        fresh.connect(host, Integer.parseInt(port), account, authCode);
        return fresh;
    }

    public void shutdown() {
        Transport t;
        while ((t = transportPool.poll()) != null) {
            closeQuietly(t);
        }
    }

    private void closeQuietly(Transport t) {
        if (t != null) {
            try {
                t.close();
            } catch (Exception ignored) {
            }
        }
    }
}
