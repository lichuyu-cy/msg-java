package cn.bitoffer.msgcenter.mapper;

import cn.bitoffer.msgcenter.model.SourceQuotaModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface SourceQuotaMapper {

    void save(@Param("sourceQuotaModel") SourceQuotaModel sourceQuotaModel);

    int update(@Param("sourceQuotaModel") SourceQuotaModel sourceQuotaModel);

    int deleteBySourceAndChannel(@Param("sourceId") String sourceId, @Param("channel") int channel);

    SourceQuotaModel getSourceQuota(@Param("channel") int channel, @Param("sourceId") String sourceId);
}
