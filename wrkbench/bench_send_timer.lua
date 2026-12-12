-- 压测脚本：模拟定时消息预约（预约 5 秒后触发，验证 MySQL + Redis ZSet 秒级桶 + Redisson 选主调度）
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"

local counter = 0

function request()
    counter = counter + 1
    local phone = string.format("139%08d", (counter % 100000000))
    local triggerTsMs = (os.time() + 5) * 1000
    local body = string.format(
        '{"to":"%s","subject":"定时提醒","templateId":"tpl_sms_bench","templateData":{"code":"%06d"},"priority":2,"sendTimestamp":%d}',
        phone, (counter % 1000000), triggerTsMs
    )
    return wrk.format("POST", "/msg/send_msg", wrk.headers, body)
end
