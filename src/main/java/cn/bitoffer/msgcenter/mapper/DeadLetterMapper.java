package cn.bitoffer.msgcenter.mapper;

import cn.bitoffer.msgcenter.model.DeadLetterModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface DeadLetterMapper {

    void upsert(@Param("model") DeadLetterModel model);

    DeadLetterModel getByMsgId(@Param("msgId") String msgId);

    List<DeadLetterModel> listByStatus(@Param("status") int status, @Param("limit") int limit);

    int updateStatus(@Param("msgId") String msgId, @Param("expectedStatus") int expectedStatus, @Param("targetStatus") int targetStatus);
}
