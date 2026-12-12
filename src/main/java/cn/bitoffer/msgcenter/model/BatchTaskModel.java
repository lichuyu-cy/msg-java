package cn.bitoffer.msgcenter.model;

import cn.bitoffer.common.model.BaseModel;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.io.Serializable;

/**
 * 批量发送任务进度表（对应 t_msg_batch_task）
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class BatchTaskModel extends BaseModel implements Serializable {

    private Long id;

    private String batchId;

    private String templateId;

    private String sourceId;

    private int channel;

    private int priority;

    private int totalCount;

    private int dispatchedCount;

    private int successCount;

    private int failCount;

    /** 1:拆包中, 2:推送中, 3:已完成 */
    private int status;

    private String traceId;
}
