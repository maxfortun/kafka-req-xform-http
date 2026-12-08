/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.common.requests.transform;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Header values that never go into a log: credentials (Authorization, cookies, API keys, tokens). A header is
 * sensitive when its name contains a match of the pattern, case-insensitive: KAFKA_XFORM_HTTP_SENSITIVE_HEADERS, or
 * DEFAULT_NAMES. Only what is logged is masked: the headers sent and kept are unchanged.
 */
public final class Sensitive {
    public static final String MASK = "***";
    static final String DEFAULT_NAMES = "authorization|cookie|api[-_.]?key|token|secret|passw|credential|session|signature";

    private static final Pattern NAMES = compile(System.getenv("KAFKA_XFORM_HTTP_SENSITIVE_HEADERS"));
    // name=value pairs in a string such as headers.http ("a=1, x-api-key=...") or a URL's query
    private static final Pattern PAIR = Pattern.compile("([^\\s,;&?=]+)(\\s*=\\s*)([^\\s,;&]*)");

    private Sensitive() {
    }

    static Pattern compile(String names) {
        return Pattern.compile(null == names || names.isBlank() ? DEFAULT_NAMES : names, Pattern.CASE_INSENSITIVE);
    }

    static boolean isSensitive(Pattern names, String name) {
        return null != name && names.matcher(name).find();
    }

    public static boolean isSensitive(String name) {
        return isSensitive(NAMES, name);
    }

    /** The value to log for header name: MASK if the name is sensitive. */
    public static String mask(String name, String value) {
        return null != value && isSensitive(name) ? MASK : value;
    }

    /** A config or header value to log: masked when its name is sensitive, else with its sensitive pairs masked. */
    public static String forLog(String name, String value) {
        return isSensitive(name) ? mask(name, value) : maskPairs(value);
    }

    /** s with the value of each sensitive name=value pair masked (a string without pairs is unchanged). */
    public static String maskPairs(String s) {
        if (null == s) {
            return null;
        }
        Matcher m = PAIR.matcher(s);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, Matcher.quoteReplacement(m.group(1) + m.group(2) + mask(m.group(1), m.group(3))));
        }
        m.appendTail(out);
        return out.toString();
    }

    /**
     * One "name=value" (or "name: value") entry that failed to parse: masked whole when it names a sensitive header,
     * since its value can't be told apart.
     */
    public static String maskEntry(String entry) {
        return null != entry && isSensitive(entry) ? entry.split("\\s*[=:]", 2)[0] + "=" + MASK : entry;
    }
}
