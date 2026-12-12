package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.DeadLetterModel;

import java.util.List;

/**
 * 死信消息查询与人工重放补偿服务
 */
public interface DeadLetterService {

    List<DeadLetterModel> listPendingDeadLetters(int limit);

    void replayDeadLetter(String msgId);
}
