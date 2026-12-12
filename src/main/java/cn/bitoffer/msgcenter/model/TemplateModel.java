package cn.bitoffer.msgcenter.model;

import cn.bitoffer.common.model.BaseModel;
import lombok.Data;
import lombok.EqualsAndHashCode;

import java.io.Serializable;

@Data
@EqualsAndHashCode(callSuper = true)
public class TemplateModel extends BaseModel implements Serializable {

    private Long id;

    private String templateId;

    private String relTemplateId;

    private String name;

    private String signName;

    private String sourceId;

    private int channel;

    private String subject;

    private String content;

    private int status;

    private String auditRemark;
}
