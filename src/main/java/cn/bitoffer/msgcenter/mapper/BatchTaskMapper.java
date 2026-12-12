package cn.bitoffer.msgcenter.mapper;

import cn.bitoffer.msgcenter.model.BatchTaskModel;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface BatchTaskMapper {

    void save(@Param("task") BatchTaskModel task);

    BatchTaskModel getByBatchId(@Param("batchId") String batchId);

    List<BatchTaskModel> listRecent(@Param("limit") int limit);

    int updateDispatchedAndStatus(@Param("batchId") String batchId,
                                  @Param("dispatchedCount") int dispatchedCount,
                                  @Param("failCount") int failCount,
                                  @Param("status") int status);

    int incrementSuccess(@Param("batchId") String batchId);

    int incrementFail(@Param("batchId") String batchId);

    int tryMarkCompleted(@Param("batchId") String batchId);
}
