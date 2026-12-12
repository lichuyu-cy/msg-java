package cn.bitoffer.msgcenter.tools;

import cn.bitoffer.msgcenter.common.conf.SendMsgConf;
import cn.bitoffer.msgcenter.constant.Constants;
import cn.bitoffer.msgcenter.enums.MsgStatus;
import cn.bitoffer.msgcenter.mapper.MsgRecordMapper;
import cn.bitoffer.msgcenter.model.MsgRecordModel;
import cn.bitoffer.msgcenter.model.TemplateModel;
import cn.bitoffer.msgcenter.model.dto.SendMsgReq;
import cn.bitoffer.msgcenter.utils.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

@Service
@Slf4j
public class MsgRecordServiceImpl implements MsgRecordService {

    @Autowired
    private MsgRecordMapper msgRecordMapper;

    @Autowired
    private SendMsgConf sendMsgConf;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public MsgRecordModel GetMsgRecordWithCache(String msgId) {
        return getMsgRecordWithCache(msgId);
    }

    @Override
    public void CreateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status) {
        MsgRecordModel msgRd = buildRecord(msgId, sendMsgReq, tp, status);
        msgRecordMapper.save(msgRd);
        // 新生成的雪花 msgId 此前不会存在于缓存，省去一次多余的 Redis DEL RTT
    }

    @Override
    public boolean tryInsertProcessingRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp) {
        MsgRecordModel msgRd = buildRecord(msgId, sendMsgReq, tp, MsgStatus.Processiong);
        return msgRecordMapper.insertIgnore(msgRd) > 0;
    }

    private MsgRecordModel buildRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status) {
        MsgRecordModel msgRd = new MsgRecordModel();
        msgRd.setMsgId(msgId);
        msgRd.setTo(sendMsgReq.getTo());
        msgRd.setSubject(sendMsgReq.getSubject() != null ? sendMsgReq.getSubject() : tp.getSubject());
        msgRd.setTemplateId(sendMsgReq.getTemplateId());
        msgRd.setTemplateData(sendMsgReq.getTemplateData() == null ? "{}" : JSONUtil.toJsonString(sendMsgReq.getTemplateData()));
        msgRd.setSourceId(tp.getSourceId());
        msgRd.setChannel(tp.getChannel());
        msgRd.setStatus(status.getStatus());
        msgRd.setRetryCount(0);
        msgRd.setTraceId(sendMsgReq.getTraceId());
        msgRd.setBatchId(sendMsgReq.getBatchId());
        msgRd.setNotifyUrl(sendMsgReq.getNotifyUrl());
        return msgRd;
    }

    @Override
    public void CreateOrUpdateMsgRecord(String msgId, SendMsgReq sendMsgReq, TemplateModel tp, MsgStatus status) {
        MsgRecordModel msgRd = msgRecordMapper.getMsgById(msgId);
        if (msgRd == null) {
            CreateMsgRecord(msgId, sendMsgReq, tp, status);
        } else {
            msgRecordMapper.setStatus(msgId, status.getStatus());
            evictMsgRecordCache(msgId);
        }
    }

    @Override
    public boolean compareAndSetStatus(String msgId, List<Integer> expectedStatuses, MsgStatus targetStatus) {
        int rows = msgRecordMapper.compareAndSetStatus(msgId, expectedStatuses, targetStatus.getStatus());
        if (rows > 0) {
            evictMsgRecordCache(msgId);
            return true;
        }
        return false;
    }

    @Override
    public boolean compareAndSetStatusWithProvider(String msgId, List<Integer> expectedStatuses, MsgStatus targetStatus, String provider) {
        int rows = msgRecordMapper.compareAndSetStatusWithProvider(msgId, expectedStatuses, targetStatus.getStatus(), provider);
        if (rows > 0) {
            evictMsgRecordCache(msgId);
            return true;
        }
        return false;
    }

    @Override
    public void updateRetryCountAndStatus(String msgId, int newCount, MsgStatus targetStatus) {
        msgRecordMapper.updateRetryCountAndStatus(msgId, newCount, targetStatus.getStatus());
        evictMsgRecordCache(msgId);
    }

    @Override
    public void evictMsgRecordCache(String msgId) {
        if (sendMsgConf.isOpenCache() && StringUtils.isNotBlank(msgId)) {
            stringRedisTemplate.delete(Constants.REDIS_KEY_MES_RECORD + msgId);
        }
    }

    public MsgRecordModel getMsgRecordWithCache(String msgId) {
        if (StringUtils.isBlank(msgId)) {
            return null;
        }
        if (!sendMsgConf.isOpenCache()) {
            return msgRecordMapper.getMsgById(msgId);
        }

        String msgRecordCacheKey = Constants.REDIS_KEY_MES_RECORD + msgId;
        String cacheMr = stringRedisTemplate.opsForValue().get(msgRecordCacheKey);
        if (Constants.CACHE_NULL_SENTINEL.equals(cacheMr)) {
            return null;
        }
        if (StringUtils.isNotBlank(cacheMr)) {
            MsgRecordModel mr = JSONUtil.parseObject(cacheMr, MsgRecordModel.class);
            if (mr != null) {
                return mr;
            }
        }

        MsgRecordModel mr = msgRecordMapper.getMsgById(msgId);
        if (mr != null) {
            stringRedisTemplate.opsForValue().set(msgRecordCacheKey, JSONUtil.toJsonString(mr), Duration.ofSeconds(30));
        } else {
            stringRedisTemplate.opsForValue().set(msgRecordCacheKey, Constants.CACHE_NULL_SENTINEL, Duration.ofSeconds(15));
        }
        return mr;
    }
}
