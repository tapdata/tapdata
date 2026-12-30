/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.tapdata.tm.ds.utils;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceEnum;
import com.tapdata.tm.utils.AES256Util;
import org.apache.commons.lang3.StringUtils;

import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_MASK;

/**
 * @Author: Zed
 * @Date: 2021/6/30
 * @Description:
 */
public class UriRootConvertUtils {

  private final static String mongoPrefix = "mongodb://";
  public final static String mongoHiddenPwd = "*********";

  private static final Pattern MONGO_URI_USER_INFO = Pattern.compile("^mongodb(?:\\+srv)?://[^:@/?#]*:([^@/?#]*)@", Pattern.CASE_INSENSITIVE);

  public static boolean isMaskedMongoUri(Object value) {
    if (!(value instanceof String uri)) {
      return false;
    }
    Matcher matcher = MONGO_URI_USER_INFO.matcher(uri);
    return matcher.find() && isMongoUriPasswordMask(matcher.group(1));
  }

  private static boolean isMongoUriPasswordMask(String value) {
    return SSL_KEY_MASK.equals(value) || mongoHiddenPwd.equals(value);
  }

  public static String restoreMaskedMongoUri(String submitted, Object... candidates) {
    return submitted == null ? null : requireMongoUri(submitted, candidates);
  }

  private static String requireMongoUri(String submitted, Object... candidates) {
    String resolved = resolveMongoUri(submitted, candidates);
    if (resolved == null) {
      throw new BizException("Datasource.MongoUriPasswordRequired");
    }
    return resolved;
  }

  // Prefer an explicitly updated mirror, then the stored URI and its legacy representation.
  public static String resolveMongoUri(String submitted, Object... candidates) {
    if (submitted == null) {
      return null;
    }
    Matcher submittedPassword = MONGO_URI_USER_INFO.matcher(submitted);
    if (!submittedPassword.find() || !isMongoUriPasswordMask(submittedPassword.group(1))) {
      return submitted;
    }
    for (Object candidate : candidates) {
      if (candidate instanceof String uri) {
        Matcher password = MONGO_URI_USER_INFO.matcher(uri);
        if (password.find() && StringUtils.isNotBlank(password.group(1)) && !isMongoUriPasswordMask(password.group(1))) {
          return submitted.substring(0, submittedPassword.start(1)) + password.group(1)
              + submitted.substring(submittedPassword.end(1));
        }
      }
    }
    return null;
  }

  public static boolean sameMongoAddress(String submitted, Object stored) {
    return stored instanceof String uri && StringUtils.isNotBlank(uri)
        && hidePassword(submitted).equals(hidePassword(uri));
  }

  // Preserve the raw password encoding and any URI components omitted by the field editor.
  public static String applyMongoEdits(DataSourceConnectionDto connection, Object... passwordSources) {
    String submitted = connection.getDatabase_uri();
    Matcher userInfo = MONGO_URI_USER_INFO.matcher(submitted);
    if (!userInfo.find() || !isMongoUriPasswordMask(userInfo.group(1))) {
      return submitted;
    }
    String resolved;
    if (StringUtils.isNotBlank(connection.getPlain_password())) {
      String password = URLEncoder.encode(connection.getPlain_password(), StandardCharsets.UTF_8);
      resolved = submitted.substring(0, userInfo.start(1)) + password + submitted.substring(userInfo.end(1));
    } else {
      resolved = requireMongoUri(submitted, passwordSources);
    }
    int userStart = resolved.indexOf("://") + 3;
    int passwordStart = resolved.indexOf(':', userStart);
    int hostStart = resolved.indexOf('@', passwordStart) + 1;
    String username = StringUtils.isNotBlank(connection.getDatabase_username())
        ? URLEncoder.encode(connection.getDatabase_username(), StandardCharsets.UTF_8)
        : resolved.substring(userStart, passwordStart);
    String[] parts = resolved.substring(hostStart).split("\\?", 2);
    String[] address = parts[0].split("/", 2);
    String host = StringUtils.defaultIfBlank(connection.getDatabase_host(), address[0]);
    String database = address.length == 2 ? "/" + address[1] : "";
    if (connection.getDatabase_name() != null) {
      database = "/" + connection.getDatabase_name();
    }
    String options = parts.length == 2 ? "?" + parts[1] : "";
    if (connection.getAdditionalString() != null) {
      options = StringUtils.isBlank(connection.getAdditionalString()) ? "" : "?" + connection.getAdditionalString();
    }
    return resolved.substring(0, userStart) + username + resolved.substring(passwordStart, hostStart)
        + host + database + options;
  }

  public static String hidePassword(String uri) {
    return hidePassword(uri, mongoHiddenPwd);
  }

  public static String hidePassword(String uri, String mask) {
    if (StringUtils.isBlank(uri)) {
      throw new BizException("Datasource.MongoUriIsBlank", "Uri is blank.");
    }

    uri = uri.trim();

    int schemeEnd = uri.indexOf("://");
    int authorityStart = schemeEnd == -1 ? 0 : schemeEnd + 3;
    int pathStart = uri.length();
    int slashIdx = uri.indexOf('/', authorityStart);
    int queryIdx = uri.indexOf('?', authorityStart);
    int hashIdx = uri.indexOf('#', authorityStart);
    if (slashIdx != -1) {
      pathStart = Math.min(pathStart, slashIdx);
    }
    if (queryIdx != -1) {
      pathStart = Math.min(pathStart, queryIdx);
    }
    if (hashIdx != -1) {
      pathStart = Math.min(pathStart, hashIdx);
    }
    int atIdx = uri.lastIndexOf('@', pathStart - 1);
    if (atIdx < authorityStart) {
      return uri;
    }
    int colonIdx = uri.indexOf(':', authorityStart);
    if (colonIdx == -1 || colonIdx >= atIdx) {
      return uri;
    }
    return uri.substring(0, colonIdx + 1) + mask + uri.substring(atIdx);
  }

  public static String hidePasswordFailClosed(String uri, String mask) {
    String masked = hidePassword(uri, mask);
    if (!masked.equals(uri.trim())) {
      return masked;
    }
    String trimmed = uri.trim();
    int schemeEnd = trimmed.indexOf("://");
    int start = schemeEnd == -1 ? 0 : schemeEnd + 3;
    int lastAt = trimmed.lastIndexOf('@');
    int colon = trimmed.indexOf(':', start);
    if (lastAt > colon && colon >= start) {
      return trimmed.substring(0, colon + 1) + mask + trimmed.substring(lastAt);
    }
    return masked;
  }

  public static String constructUri(DataSourceConnectionDto connectionDto) {
    StringBuilder uri = new StringBuilder(mongoPrefix);
    if (DataSourceEnum.isMongoDB(connectionDto.getDatabase_type())) {
      if (StringUtils.isNotBlank(connectionDto.getDatabase_username())) {
        try {
          String encodeUserName = URLEncoder.encode(connectionDto.getDatabase_username(), "UTF-8");
          uri.append(encodeUserName);

          String plainPassword = connectionDto.getPlain_password();
          if (StringUtils.isBlank(plainPassword)) {
            plainPassword = AES256Util.Aes256Decode(connectionDto.getDatabase_password());
          }

          String encodePassword = URLEncoder.encode(plainPassword, "UTF-8");
          uri.append(":").append(encodePassword).append("@");
        } catch (UnsupportedEncodingException e) {
          throw new BizException("SystemError");
        }
      }

      uri.append(connectionDto.getDatabase_host()).append("/");
      uri.append(connectionDto.getDatabase_name());
      if (StringUtils.isNotBlank(connectionDto.getAdditionalString())) {
        uri.append("?").append(connectionDto.getAdditionalString());
      }

    }
    return uri.toString();
  }

}
