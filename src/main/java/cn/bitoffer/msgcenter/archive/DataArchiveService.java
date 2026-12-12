package cn.bitoffer.msgcenter.archive;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.mapper.MsgRecordArchiveMapper;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 生产级数据冷热分离与生命周期归档治理服务：
 * 1. 每日凌晨 03:00 由 Redisson 分布式锁选举单节点执行，防止多实例并发归档锁表
 * 2. 严格采用“先 INSERT IGNORE 写入冷表 t_msg_record_archive -> 再按 INNER JOIN 安全删除热表”两阶段归档，绝不误删未归档数据
 * 3. 支持按批小事务循环清理过期定时调度表，控制主从延迟与 InnoDB Undo Log 膨胀
 */
@Service
@Slf4j
public class DataArchiveService {

    private static final String ARCHIVE_LOCK_KEY = "XMSG:lock:data_archive";
    private static final int BATCH_SIZE = 1000;
    private static final int MAX_LOOPS_PER_RUN = 50;

    @Autowired
    private MsgRecordArchiveMapper archiveMapper;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private RedissonClient redissonClient;

    @Scheduled(cron = "0 0 3 * * ?")
    public void scheduledArchive() {
        runArchive(sendMsgConf.getArchiveRetentionDays());
    }

    public Map<String, Object> runArchive(int retentionDays) {
        int safeDays = Math.max(0, retentionDays);
        RLock lock = redissonClient.getLock(ARCHIVE_LOCK_KEY);
        boolean locked = false;
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("retentionDays", safeDays);
        try {
            locked = lock.tryLock(0, -1, TimeUnit.MILLISECONDS);
            if (!locked) {
                summary.put("skipped", true);
                summary.put("reason", "另一实例正在执行归档任务");
                return summary;
            }

            int totalCopied = 0;
            int totalDeletedHot = 0;
            int totalPurgedTimer = 0;

            for (int i = 0; i < MAX_LOOPS_PER_RUN; i++) {
                int copied = archiveMapper.copyExpiredToArchive(safeDays, BATCH_SIZE);
                int deleted = archiveMapper.deleteArchivedFromHotTable(safeDays, BATCH_SIZE);
                totalCopied += copied;
                totalDeletedHot += deleted;
                if (copied < BATCH_SIZE && deleted == 0) {
                    break;
                }
            }

            for (int i = 0; i < MAX_LOOPS_PER_RUN; i++) {
                int purged = archiveMapper.purgeExpiredTimerRecords(safeDays, BATCH_SIZE);
                totalPurgedTimer += purged;
                if (purged < BATCH_SIZE) {
                    break;
                }
            }

            long totalArchivedNow = archiveMapper.countArchived();
            summary.put("skipped", false);
            summary.put("copiedToCold", totalCopied);
            summary.put("deletedFromHot", totalDeletedHot);
            summary.put("purgedTimers", totalPurgedTimer);
            summary.put("totalColdArchiveCount", totalArchivedNow);
            log.info("[DataArchive] 冷热归档完成: {}", summary);
            return summary;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            summary.put("error", "归档线程被中断");
            return summary;
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    public long getColdArchiveCount() {
        return archiveMapper.countArchived();
    }
}
