package com.tapdata.tm.proxyprocess.constant;

import org.apache.commons.lang3.StringUtils;

import java.util.Locale;

public final class AgentProcessStatus {
    public static final String RUNNING = "RUNNING";
    public static final String OFFLINE = "OFFLINE";
    public static final String FAILED = "FAILED";

    private AgentProcessStatus() {
    }

    public static boolean valid(String status) {
        if (StringUtils.isBlank(status)) {
            return false;
        }
        status = status.toUpperCase(Locale.ROOT);
        return RUNNING.equals(status)
                || OFFLINE.equals(status)
                || FAILED.equals(status);
    }
}
