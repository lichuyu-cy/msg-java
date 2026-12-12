package cn.bitoffer.msgcenter.controller;

import cn.bitoffer.common.model.ResponseEntity;
import cn.bitoffer.msgcenter.callback.UpstreamCallbackService;
import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * 内置上游业务回调仿真接收端（用于 Web 运营后台零外部依赖直观验证“发送 -> 回执 -> HMAC 签名回调上游”闭环）
 */
@RestController
@RequestMapping("/mock/upstream_callback")
@Slf4j
public class MockUpstreamCallbackController {

    private static final int MAX_RECORDS = 50;
    private final Deque<ReceivedCallback> receivedLog = new ConcurrentLinkedDeque<>();

    @Autowired
    private SendMsgConf sendMsgConf;

    @PostMapping
    public ResponseEntity<String> receiveCallback(
            @RequestHeader(value = UpstreamCallbackService.HEADER_TIMESTAMP, required = false) String timestamp,
            @RequestHeader(value = UpstreamCallbackService.HEADER_SIGNATURE, required = false) String signature,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId,
            @RequestBody String rawBody) {
        boolean verified = false;
        if (StringUtils.isNotBlank(timestamp) && StringUtils.isNotBlank(signature)) {
            try {
                String expected = UpstreamCallbackService.computeHmacSign(sendMsgConf.getCallbackSignSecret(), timestamp, rawBody);
                verified = expected.equals(signature);
            } catch (Exception ignored) {
            }
        }

        ReceivedCallback item = new ReceivedCallback();
        item.setReceivedAt(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS").format(new Date()));
        item.setTraceId(traceId);
        item.setSignatureVerified(verified);
        item.setSignature(signature);
        item.setPayload(rawBody);

        receivedLog.addFirst(item);
        while (receivedLog.size() > MAX_RECORDS) {
            receivedLog.pollLast();
        }
        log.info("[MockUpstream] 收到消息中台异步回调: verified={}, traceId={}, body={}", verified, traceId, rawBody);
        return ResponseEntity.ok("ACK");
    }

    @GetMapping("/list")
    public ResponseEntity<List<ReceivedCallback>> listCallbacks() {
        return ResponseEntity.ok(new ArrayList<>(receivedLog));
    }

    @PostMapping("/clear")
    public ResponseEntity<Void> clearCallbacks() {
        receivedLog.clear();
        return ResponseEntity.ok();
    }

    @Data
    public static class ReceivedCallback {
        private String receivedAt;
        private String traceId;
        private boolean signatureVerified;
        private String signature;
        private String payload;
    }
}
