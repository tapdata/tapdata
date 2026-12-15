package com.tapdata.tm.ds.utils;

import com.tapdata.tm.accessToken.dto.AuthType;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.config.security.UserDetail;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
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

    public static boolean isSslField(String path) {
        return SSL_SECRET_CONFIG_PATHS.contains(path.substring(path.lastIndexOf('.') + 1));
    }

    public static boolean hasMaskedSslValue(Object value) {
        if (value instanceof Map<?, ?> fields) {
            return fields.entrySet().stream().anyMatch(entry ->
                    (isSslField(entry.getKey().toString()) && SSL_KEY_MASK.equals(entry.getValue()))
                            || hasMaskedSslValue(entry.getValue()));
        }
        return value instanceof Collection<?> values && values.stream().anyMatch(DataSourceServiceUtil::hasMaskedSslValue);
    }

    public static Map<String, Object> redactSslConfig(Map<?, ?> fields, boolean remove) {
        return copySslConfig(fields, remove ? SslAction.REMOVE : SslAction.MASK);
    }

    public static Object redactSslValue(Object value, boolean remove) {
        return copySslValue(value, remove ? SslAction.REMOVE : SslAction.MASK);
    }

    public static Map<String, Object> withoutSslPlaceholders(Map<?, ?> fields) {
        return copySslConfig(fields, SslAction.IGNORE_MASK);
    }

    private enum SslAction { MASK, REMOVE, IGNORE_MASK }

    private static Map<String, Object> copySslConfig(Map<?, ?> fields, SslAction action) {
        Map<String, Object> copy = new LinkedHashMap<>();
        fields.forEach((key, value) -> {
            String name = key.toString();
            if (!isSslField(name)) {
                copy.put(name, copySslValue(value, action));
            } else if (action == SslAction.MASK) {
                copy.put(name, value == null || (value instanceof String text && text.isBlank()) ? value : SSL_KEY_MASK);
            } else if (action == SslAction.IGNORE_MASK && !SSL_KEY_MASK.equals(value)) {
                copy.put(name, value);
            }
        });
        return copy;
    }

    private static Object copySslValue(Object value, SslAction action) {
        if (value instanceof Map<?, ?> fields) {
            return copySslConfig(fields, action);
        }
        if (value instanceof Collection<?> values) {
            return values.stream().map(item -> copySslValue(item, action)).toList();
        }
        return value;
    }

    // Work on copies so resolving a marker for an agent never modifies the browser's request.
    public static Map<String, Object> restoreSslSecrets(Map<?, ?> submitted, Map<?, ?> stored) {
        return restoreSslSecrets(submitted, stored, "", (path, value, saved) ->
                saved != null && !(saved instanceof String text && text.isBlank())
                        && (value == null || SSL_KEY_MASK.equals(value)));
    }

    @FunctionalInterface
    public interface SslRestoreRule {
        boolean shouldRestore(String path, Object submitted, Object stored);
    }

    public static Map<String, Object> restoreSslSecrets(Map<?, ?> submitted, Map<?, ?> stored, SslRestoreRule rule) {
        return restoreSslSecrets(submitted, stored, "", rule);
    }

    private static Map<String, Object> restoreSslSecrets(Map<?, ?> submitted, Map<?, ?> stored,
                                                         String prefix, SslRestoreRule rule) {
        Map<String, Object> result = new LinkedHashMap<>();
        submitted.forEach((key, value) -> result.put(key.toString(), value));
        if (stored == null) {
            return result;
        }
        stored.forEach((key, saved) -> {
            String name = key.toString();
            Object value = submitted.get(key);
            String path = prefix + name;
            if (isSslField(name)) {
                if (rule.shouldRestore(path, value, saved)) {
                    result.put(name, saved);
                }
            } else if (saved instanceof Map<?, ?> nested && !submitted.containsKey(key)) {
                // An omitted TLS block keeps its certificate and options together with its credentials.
                if (!restoreSslSecrets(Map.of(), nested, path + ".", rule).isEmpty()) {
                    result.put(name, withoutSslPlaceholders(nested));
                }
            } else if (saved instanceof Map<?, ?> nested && value instanceof Map<?, ?> fields) {
                result.put(name, restoreSslSecrets(fields, nested, path + ".", rule));
            } else if (saved instanceof List<?> oldItems && value instanceof List<?> items) {
                result.put(name, restoreSslList(items, oldItems, path, rule));
            }
        });
        return result;
    }

    private static List<Object> restoreSslList(List<?> items, List<?> stored, String path, SslRestoreRule rule) {
        List<Object> copy = new ArrayList<>(items);
        for (int i = 0; i < Math.min(items.size(), stored.size()); i++) {
            if (items.get(i) instanceof Map<?, ?> item && stored.get(i) instanceof Map<?, ?> saved) {
                copy.set(i, restoreSslSecrets(item, saved, path + "." + i + ".", rule));
            } else if (items.get(i) instanceof List<?> nested && stored.get(i) instanceof List<?> oldItems) {
                copy.set(i, restoreSslList(nested, oldItems, path + "." + i, rule));
            }
        }
        return copy;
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
