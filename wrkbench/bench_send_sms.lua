-- 压测脚本：模拟高/中/低混合优先级短信发送（开箱即用，命中预置模板 tpl_sms_bench）
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"

local counter = 0

function request()
    counter = counter + 1
    local priority = (counter % 3) + 1
    local phone = string.format("138%08d", (counter % 100000000))
    local code = string.format("%06d", (counter % 1000000))
    local body = string.format(
        '{"to":"%s","subject":"验证码","templateId":"tpl_sms_bench","templateData":{"code":"%s"},"priority":%d}',
        phone, code, priority
    )
    return wrk.format("POST", "/msg/send_msg", wrk.headers, body)
end
