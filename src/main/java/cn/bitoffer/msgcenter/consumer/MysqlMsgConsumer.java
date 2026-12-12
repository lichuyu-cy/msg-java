package cn.bitoffer.msgcenter.consumer;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.consumer.poll.MysqlMsgPollTask;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.enums.PriorityEnum;
import cn.bitoffer.msgcenter.mapper.MsgQueueMapper;
import cn.bitoffer.msgcenter.model.MsgQueueModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import cn.bitoffer.msgcenter.utils.SQLUtil;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * MySQL 队列降级消费者（仅当 send-msg-conf.mysql-as-mq=true 时启用，改造为 Redisson 非阻塞分布式锁防重扫）
 */
@Component
@Slf4j
public class MysqlMsgConsumer {

    @Autowired
    private MsgQueueMapper msgQueueMapper;

    @Autowired
    private MysqlMsgPollTask mysqlMsgPollTask;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private RedissonClient redissonClient;

    @Scheduled(fixedDelay = 1000)
    public void consumeAllPriorities() {
        // 默认 Kafka 主链路模式下直接返回，零 Redis/DB 开销
        if (!sendMsgConf.isMysqlAsMq()) {
            return;
        }
        consumeMySQLMsgWithLock(PriorityEnum.PRIORITY_HIGH, 60);
        consumeMySQLMsgWithLock(PriorityEnum.PRIORITY_MIDDLE, 30);
        consumeMySQLMsgWithLock(PriorityEnum.PRIORITY_LOW, 10);
        consumeMySQLMsgWithLock(PriorityEnum.PRIORITY_RETRY, 10);
    }

    private void consumeMySQLMsgWithLock(PriorityEnum priorityEnum, int pullNum) {
        String lockKey = Constants.REDIS_KEY_MYSQL_LEADER_LOCK_PREFIX + PriorityEnum.GetPriorityStr(priorityEnum.getPriorty());
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = false;
        try {
            locked = lock.tryLock(0, -1, TimeUnit.MILLISECONDS);
            if (!locked) {
                return;
            }
            consumeMySQLMsg(priorityEnum, pullNum);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("[MysqlMsgConsumer] 扫描降级队列异常 priority={}", priorityEnum, e);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void consumeMySQLMsg(PriorityEnum priority, int pullNum) {
        String tableName = Constants.TableNamePre_MsgQueue + PriorityEnum.GetPriorityStr(priority.getPriorty());
        List<MsgQueueModel> msgList = msgQueueMapper.getMsgsByStatus(tableName, MsgStatus.Pending.getStatus(), pullNum);
        if (msgList == null || msgList.isEmpty()) {
            return;
        }

        List<String> msgIdList = msgList.stream()
                .map(MsgQueueModel::getMsgId)
                .collect(Collectors.toList());
        String msgIdListStr = SQLUtil.convertListToSQLString(msgIdList);
        msgQueueMapper.batchSetStatus(tableName, msgIdListStr, MsgStatus.Processiong.getStatus());

        for (MsgQueueModel dbModel : msgList) {
            SendMsgReq req = new SendMsgReq();
            req.setMsgID(dbModel.getMsgId());
            req.setPriority(dbModel.getPriority());
            req.setTo(dbModel.getTo());
            req.setSubject(dbModel.getSubject());
            req.setTemplateId(dbModel.getTemplateId());
            Map<String, String> templateData = JSONUtil.parseMap(dbModel.getTemplateData(), String.class, String.class);
            req.setTemplateData(templateData);
            mysqlMsgPollTask.asyncHandleMsg(req);
        }
    }
}
