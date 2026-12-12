package cn.bitoffer.msgcenter.service;

import cn.bitoffer.msgcenter.model.BatchTaskModel;
import cn.bitoffer.msgcenter.model.dto.BatchSendReq;

import java.util.List;

/**
 * 批量发送异步拆包与批次进度追踪服务
 */
public interface BatchSendService {

    BatchTaskModel submitBatchSend(BatchSendReq req);

    BatchTaskModel getBatchProgress(String batchId);

    List<BatchTaskModel> listRecentBatches(int limit);
}
