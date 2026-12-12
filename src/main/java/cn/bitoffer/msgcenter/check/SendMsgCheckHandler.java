package cn.bitoffer.msgcenter.check;

/**
 * 消息发送前置校验责任链节点接口
 * 遵循开闭原则（OCP）：新增敏感词、签名或自定义业务规则校验只需实现该接口并标注 @Order
 */
public interface SendMsgCheckHandler {

    /**
     * 校验名称（用于日志追踪）
     */
    String name();

    /**
     * 执行前置校验，校验不通过时抛出 BusinessException 短路终止责任链
     */
    void check(SendMsgCheckContext context);
}
