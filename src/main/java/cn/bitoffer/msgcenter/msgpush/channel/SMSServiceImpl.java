package cn.bitoffer.msgcenter.msgpush.channel;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.exception.BusinessException;
import cn.bitoffer.msgcenter.exception.ErrorCode;
import cn.bitoffer.msgcenter.msgpush.MsgPushService;
import cn.bitoffer.msgcenter.msgpush.base.ChannelMsgBase;
import cn.bitoffer.msgcenter.msgpush.provider.ChannelFaultSimulator;
import cn.bitoffer.msgcenter.msgpush.provider.SharedHttpClientHolder;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 短信多供应商推送服务（支持 real 真实阿里云主 + 腾讯云备 / mock 仿真主备容灾 + 自动运营商送达回执回调）
 */
@Service
@Slf4j
public class SMSServiceImpl implements MsgPushService {

    public static final String PROVIDER_ALIYUN = "ALIYUN_SMS_PRIMARY";
    public static final String PROVIDER_TENCENT = "TENCENT_SMS_BACKUP";
    public static final String PROVIDER_MOCK_PRIMARY = "MOCK_SMS_PRIMARY";
    public static final String PROVIDER_MOCK_BACKUP = "MOCK_SMS_BACKUP";

    private static final ObjectMapper RAW_MAPPER = new ObjectMapper();

    private final ScheduledExecutorService receiptSimulatorExecutor = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "sms-receipt-sim-");
        t.setDaemon(true);
        return t;
    });

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private SharedHttpClientHolder httpClientHolder;

    @Autowired
    private ChannelFaultSimulator faultSimulator;

    @Autowired(required = false)
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public void pushMsg(ChannelMsgBase msgBase) {
        boolean realMode = "real".equalsIgnoreCase(sendMsgConf.getSmsProviderMode());
        if (realMode) {
            sendViaRealProviders(msgBase);
        } else {
            sendViaMockProviders(msgBase);
        }
    }

    private boolean isBackupPreferred() {
        if (stringRedisTemplate == null) {
            return false;
        }
        try {
            String preferred = stringRedisTemplate.opsForValue().get(Constants.REDIS_KEY_PREFERRED_ROUTE + "SMS");
            return "BACKUP".equalsIgnoreCase(preferred);
        } catch (Exception e) {
            log.warn("[SmsRoute] 读取主备路由偏好失败，回退默认 PRIMARY: {}", e.getMessage());
            return false;
        }
    }

    /**
     * 真实多供应商容灾路由：支持按首选路由优先阿里云或腾讯云，异常自动切换另一通道
     */
    private void sendViaRealProviders(ChannelMsgBase msgBase) {
        boolean backupFirst = isBackupPreferred();
        RuntimeException firstEx = null;
        if (backupFirst) {
            if (StringUtils.isNotBlank(sendMsgConf.getTencentSmsSecretId())) {
                try {
                    faultSimulator.maybeInjectFault(PROVIDER_TENCENT);
                    callTencentSmsApi(msgBase);
                    msgBase.setExecutedProvider(PROVIDER_TENCENT);
                    return;
                } catch (RuntimeException ex) {
                    firstEx = ex;
                    log.warn("[SmsFailover] 首选备用腾讯云 SMS 失败，回退阿里云 SMS: {}", ex.getMessage());
                }
            }
            if (StringUtils.isNotBlank(sendMsgConf.getAliyunSmsAccessKeyId())) {
                faultSimulator.maybeInjectFault(PROVIDER_ALIYUN);
                callAliyunSmsApi(msgBase);
                msgBase.setExecutedProvider(PROVIDER_ALIYUN);
                return;
            }
        } else {
            if (StringUtils.isNotBlank(sendMsgConf.getAliyunSmsAccessKeyId())) {
                try {
                    faultSimulator.maybeInjectFault(PROVIDER_ALIYUN);
                    callAliyunSmsApi(msgBase);
                    msgBase.setExecutedProvider(PROVIDER_ALIYUN);
                    return;
                } catch (RuntimeException ex) {
                    firstEx = ex;
                    log.warn("[SmsFailover] 主通道阿里云 SMS 失败，自动切换备用腾讯云 SMS: {}", ex.getMessage());
                }
            }
            if (StringUtils.isNotBlank(sendMsgConf.getTencentSmsSecretId())) {
                faultSimulator.maybeInjectFault(PROVIDER_TENCENT);
                callTencentSmsApi(msgBase);
                msgBase.setExecutedProvider(PROVIDER_TENCENT);
                return;
            }
        }
        throw firstEx != null ? firstEx : new BusinessException(ErrorCode.PUSH_MSG_ERROR, "real 模式下未配置阿里云或腾讯云短信凭证");
    }

    /**
     * 仿真多供应商主备容灾（支持手动首选主备路由、零费用演练容灾切换、Sentinel 熔断，并在受理后异步模拟运营商回执回调）
     */
    private void sendViaMockProviders(ChannelMsgBase msgBase) {
        boolean backupFirst = isBackupPreferred();
        String firstProvider = backupFirst ? PROVIDER_MOCK_BACKUP : PROVIDER_MOCK_PRIMARY;
        String fallbackProvider = backupFirst ? PROVIDER_MOCK_PRIMARY : PROVIDER_MOCK_BACKUP;
        String usedProvider;
        try {
            faultSimulator.maybeInjectFault(firstProvider);
            usedProvider = firstProvider;
        } catch (RuntimeException primaryEx) {
            log.warn("[SmsFailover] 仿真首选通道 {} 故障，自动切换容灾通道 {}: {}",
                    firstProvider, fallbackProvider, primaryEx.getMessage());
            faultSimulator.maybeInjectFault(fallbackProvider);
            usedProvider = fallbackProvider;
        }
        msgBase.setExecutedProvider(usedProvider);
        log.debug("[SMS:{}] 仿真短信网关受理成功: to={}, msgId={}", usedProvider, msgBase.getTo(), msgBase.getMsgId());

        // 若携带上游 notifyURL，模拟运营商在 500ms 后异步推送最终送达回执（DELIVRD）至 /msg/receipt/sms
        if (StringUtils.isNotBlank(msgBase.getNotifyURL()) && StringUtils.isNotBlank(msgBase.getMsgId())) {
            final String providerFinal = usedProvider;
            receiptSimulatorExecutor.schedule(() -> fireSimulatedReceipt(msgBase.getMsgId(), providerFinal),
                    500, TimeUnit.MILLISECONDS);
        }
    }

    private void fireSimulatedReceipt(String msgId, String provider) {
        try {
            ChannelFaultSimulator.FaultRule rule = faultSimulator.getRule(provider);
            if (rule != null && rule.isDropReceipt()) {
                log.warn("[SmsReceiptSim] 命中 dropReceipt 静默故障演练，丢弃回执: msgId={}, provider={}", msgId, provider);
                return;
            }
            boolean forceUndelivered = rule != null && rule.isForceUndelivered();
            String url = StringUtils.removeEnd(sendMsgConf.getSelfBaseUrl(), "/") + "/msg/receipt/sms";
            Map<String, Object> receipt = new LinkedHashMap<>();
            receipt.put("msgId", msgId);
            receipt.put("delivered", !forceUndelivered);
            receipt.put("provider", provider);
            receipt.put("receiptCode", forceUndelivered ? "ERR_SIGN_EXPIRED" : "DELIVRD");
            receipt.put("receiptMessage", forceUndelivered ? "签名过期或运营商拦截" : ("Carrier delivery confirmed by " + provider));
            receipt.put("reportTimestamp", System.currentTimeMillis());

            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(3))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(RAW_MAPPER.writeValueAsString(receipt), StandardCharsets.UTF_8))
                    .build();
            httpClientHolder.getClient().sendAsync(req, HttpResponse.BodyHandlers.discarding());
        } catch (Exception e) {
            log.warn("[SmsReceiptSim] 模拟运营商回执推送异常 msgId={}", msgId, e);
        }
    }

    /**
     * 阿里云短信 SendSms REST API（含官方 HMAC-SHA1 规范化请求签名）
     */
    private void callAliyunSmsApi(ChannelMsgBase msgBase) {
        try {
            TreeMap<String, String> params = new TreeMap<>();
            params.put("AccessKeyId", sendMsgConf.getAliyunSmsAccessKeyId());
            params.put("Action", "SendSms");
            params.put("Format", "JSON");
            params.put("PhoneNumbers", msgBase.getTo());
            params.put("RegionId", "cn-hangzhou");
            params.put("SignName", StringUtils.defaultIfBlank(msgBase.getSignName(), sendMsgConf.getAliyunSmsSignName()));
            params.put("SignatureMethod", "HMAC-SHA1");
            params.put("SignatureNonce", UUID.randomUUID().toString());
            params.put("SignatureVersion", "1.0");
            params.put("TemplateCode", StringUtils.defaultString(msgBase.getRelTemplateId(), msgBase.getTemplateId()));
            params.put("TemplateParam", RAW_MAPPER.writeValueAsString(
                    msgBase.getTemplateData() == null ? Collections.emptyMap() : msgBase.getTemplateData()));
            SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'");
            df.setTimeZone(TimeZone.getTimeZone("GMT"));
            params.put("Timestamp", df.format(new Date()));
            params.put("Version", "2017-05-25");

            StringBuilder canonical = new StringBuilder();
            for (Map.Entry<String, String> entry : params.entrySet()) {
                if (canonical.length() > 0) canonical.append("&");
                canonical.append(percentEncode(entry.getKey())).append("=").append(percentEncode(entry.getValue()));
            }
            String stringToSign = "POST&%2F&" + percentEncode(canonical.toString());
            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec((sendMsgConf.getAliyunSmsAccessKeySecret() + "&").getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
            String signature = Base64.getEncoder().encodeToString(mac.doFinal(stringToSign.getBytes(StandardCharsets.UTF_8)));

            String formBody = "Signature=" + percentEncode(signature) + "&" + canonical;
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("https://dysmsapi.aliyuncs.com/"))
                    .timeout(Duration.ofMillis(Math.max(1500, sendMsgConf.getChannelTimeoutMs())))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString(formBody, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> resp = httpClientHolder.getClient().send(request, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 || !resp.body().contains("\"Code\":\"OK\"")) {
                throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "阿里云 SMS 返回异常: " + resp.body());
            }
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "调用阿里云 SMS 异常: " + e.getMessage());
        }
    }

    /**
     * 腾讯云短信 SendSms REST API（含官方 TC3-HMAC-SHA256 签名）
     */
    private void callTencentSmsApi(ChannelMsgBase msgBase) {
        try {
            String host = "sms.tencentcloudapi.com";
            String service = "sms";
            long timestamp = System.currentTimeMillis() / 1000L;
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
            sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
            String date = sdf.format(new Date(timestamp * 1000L));

            Map<String, Object> payloadMap = new LinkedHashMap<>();
            payloadMap.put("PhoneNumberSet", Collections.singletonList(msgBase.getTo()));
            payloadMap.put("SmsSdkAppId", sendMsgConf.getTencentSmsSdkAppId());
            payloadMap.put("SignName", StringUtils.defaultIfBlank(msgBase.getSignName(), sendMsgConf.getTencentSmsSignName()));
            payloadMap.put("TemplateId", StringUtils.defaultString(msgBase.getRelTemplateId(), msgBase.getTemplateId()));
            payloadMap.put("TemplateParamSet", msgBase.getTemplateData() == null
                    ? Collections.emptyList() : new ArrayList<>(msgBase.getTemplateData().values()));
            String payload = RAW_MAPPER.writeValueAsString(payloadMap);

            String hashedPayload = sha256Hex(payload);
            String canonicalRequest = "POST\n/\n\ncontent-type:application/json; charset=utf-8\nhost:" + host + "\n\ncontent-type;host\n" + hashedPayload;
            String credentialScope = date + "/" + service + "/tc3_request";
            String stringToSign = "TC3-HMAC-SHA256\n" + timestamp + "\n" + credentialScope + "\n" + sha256Hex(canonicalRequest);

            byte[] secretDate = hmacSha256(("TC3" + sendMsgConf.getTencentSmsSecretKey()).getBytes(StandardCharsets.UTF_8), date);
            byte[] secretService = hmacSha256(secretDate, service);
            byte[] secretSigning = hmacSha256(secretService, "tc3_request");
            String signature = bytesToHex(hmacSha256(secretSigning, stringToSign));

            String authorization = "TC3-HMAC-SHA256 Credential=" + sendMsgConf.getTencentSmsSecretId() + "/" + credentialScope
                    + ", SignedHeaders=content-type;host, Signature=" + signature;

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("https://" + host))
                    .timeout(Duration.ofMillis(Math.max(1500, sendMsgConf.getChannelTimeoutMs())))
                    .header("Content-Type", "application/json; charset=utf-8")
                    .header("Host", host)
                    .header("X-TC-Action", "SendSms")
                    .header("X-TC-Version", "2021-01-11")
                    .header("X-TC-Region", "ap-guangzhou")
                    .header("X-TC-Timestamp", String.valueOf(timestamp))
                    .header("Authorization", authorization)
                    .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                    .build();

            HttpResponse<String> resp = httpClientHolder.getClient().send(request, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200 || resp.body().contains("\"Error\"")) {
                throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "腾讯云 SMS 返回异常: " + resp.body());
            }
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException(ErrorCode.PUSH_MSG_ERROR, "调用腾讯云 SMS 异常: " + e.getMessage());
        }
    }

    private static String percentEncode(String val) {
        return URLEncoder.encode(val, StandardCharsets.UTF_8)
                .replace("+", "%20").replace("*", "%2A").replace("%7E", "~");
    }

    private static String sha256Hex(String s) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return bytesToHex(md.digest(s.getBytes(StandardCharsets.UTF_8)));
    }

    private static byte[] hmacSha256(byte[] key, String msg) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(msg.getBytes(StandardCharsets.UTF_8));
    }

    private static String bytesToHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
