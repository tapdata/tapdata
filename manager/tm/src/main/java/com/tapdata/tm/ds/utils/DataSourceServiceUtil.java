package com.tapdata.tm.ds.utils;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.config.security.UserDetail;

import java.util.List;
import java.util.Map;

public class DataSourceServiceUtil {
    public static final String SSL_KEY_CONFIG_PATH = "sslKey";
    public static final String SSL_KEY_MASK = "******";
    public static final String SSL_PASSPHRASE_CONFIG_PATH = "sslPass";
    public static final List<String> SSL_SECRET_CONFIG_PATHS = List.of(
            SSL_KEY_CONFIG_PATH, SSL_PASSPHRASE_CONFIG_PATH, "sslKeyPassword");

    private DataSourceServiceUtil() {

    }

    public static boolean isAccessCodeSession(UserDetail user) {
        return AuthType.ACCESS_CODE.getValue().equals(user.getAuthType());
    }

    public static void restoreSslSecrets(Map<? super String, Object> config, Map<String, Object> storedConfig,
                                         Iterable<String> paths) {
        for (String path : paths) {
            Object submitted = config.get(path);
            if (submitted == null || SSL_KEY_MASK.equals(submitted)) {
                Object stored = storedConfig == null ? null : storedConfig.get(path);
                if (stored != null) {
                    config.put(path, stored);
                } else if (config.containsKey(path)) {
                    config.remove(path);
                }
            }
        }
    }

    public static void setAccessNodeInfoFromOldConnectionDto(DataSourceConnectionDto oldConnection, DataSourceConnectionDto update) {
        if (null == oldConnection){
            return;
        }
        if (null == update) {
            return;
        }
        if (null == update.getAccessNodeType()) {
            update.setAccessNodeType(oldConnection.getAccessNodeType());
        }
        if (null == update.getAccessNodeProcessId()) {
            update.setAccessNodeProcessId(oldConnection.getAccessNodeProcessId());
        }
    }
}
