package cn.bitoffer.msgcenter.enums;

public enum ChannelEnum {
    Channel_EMAIL(1, "EMAIL"),
    Channel_SMS(2, "SMS"),
    Channel_LARK(3, "LARK");

    private final int channel;
    private final String code;

    ChannelEnum(int channel, String code) {
        this.channel = channel;
        this.code = code;
    }

    public int getChannel() {
        return this.channel;
    }

    public String getCode() {
        return this.code;
    }

    public static ChannelEnum fromChannel(int channel) {
        for (ChannelEnum item : values()) {
            if (item.channel == channel) {
                return item;
            }
        }
        return null;
    }
}
