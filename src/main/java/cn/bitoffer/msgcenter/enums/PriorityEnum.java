package cn.bitoffer.msgcenter.enums;

public enum PriorityEnum {
    PRIORITY_LOW(1, "low"),
    PRIORITY_MIDDLE(2, "middle"),
    PRIORITY_HIGH(3, "high"),
    PRIORITY_RETRY(4, "retry"),
    PRIORITY_DLQ(5, "dlq");

    private final int priorty;
    private final String code;

    PriorityEnum(int priorty, String code) {
        this.priorty = priorty;
        this.code = code;
    }

    public int getPriorty() {
        return this.priorty;
    }

    public String getCode() {
        return this.code;
    }

    public static boolean isValidUserPriority(int priority) {
        return priority == PRIORITY_LOW.priorty
                || priority == PRIORITY_MIDDLE.priorty
                || priority == PRIORITY_HIGH.priorty;
    }

    public static String GetPriorityStr(int priorty) {
        for (PriorityEnum item : values()) {
            if (item.priorty == priorty) {
                return item.code;
            }
        }
        return PRIORITY_LOW.code;
    }
}
