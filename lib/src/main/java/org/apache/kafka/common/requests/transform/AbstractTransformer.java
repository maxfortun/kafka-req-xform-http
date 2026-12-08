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

import java.io.DataOutputStream;
import java.io.IOException;

import java.nio.ByteBuffer;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.DefaultRecord;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.TimestampType;

import org.apache.kafka.common.utils.internals.ByteBufferOutputStream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class AbstractTransformer {
    private static final Logger log = LoggerFactory.getLogger(AbstractTransformer.class);

    protected final String transformerName;

    private ResourceBundle resources = null;

    protected final String topicNamePattern;
    // Request headers are looked up with each prefix in order; the first one found wins.
    protected final List<String> headerPrefixes;
    // Primary prefix, used for headers the transformer writes.
    protected final String headerPrefix;
    // Matches headers with any of the prefixes.
    protected final String headerPrefixPattern;

    public AbstractTransformer(String transformerName) {
        this.transformerName = transformerName;

        topicNamePattern = appConfig("topics.namePattern");
        headerPrefixes = parseHeaderPrefixes(appConfig("headers.prefix"), transformerName+"-broker-");
        headerPrefix = headerPrefixes.get(0);
        headerPrefixPattern = "(?i)^(" + headerPrefixes.stream().map(Pattern::quote).collect(Collectors.joining("|")) + ").*$";
    }

    static List<String> parseHeaderPrefixes(String value, String defaultValue) {
        if(null != value) {
            List<String> prefixes = Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(prefix -> !prefix.isEmpty())
                .collect(Collectors.toList());
            if(!prefixes.isEmpty()) {
                return prefixes;
            }
        }
        return Arrays.asList(defaultValue);
    }

    protected String appConfig(String key, String defaultValue) {
        String value = appConfig(key);
        if(null != value) {
            return value;
        }
        return defaultValue;
    }

    protected String appConfig(String key) {
        String fullKey = transformerName+"-"+key;
        String value = System.getProperty(fullKey);
        if(null != value) {
            log.trace("{}: appConfig prop {} = {}", transformerName, fullKey, Sensitive.forLog(fullKey, value));
            return value;
        }
        
        fullKey = transformerName.replaceAll("[.-]", "_")+"_"+key;
        value = System.getenv(fullKey);
        if(null != value) {
            log.trace("{}: appConfig env {} = {}", transformerName, fullKey, Sensitive.forLog(fullKey, value));
            return value;
        }
        
        try {
            if(null == resources) {
                resources = ResourceBundle.getBundle(transformerName);
            }

            fullKey = key;
            value = resources.getString(key);
        } catch(Exception e) {
        }

        if(null != value) {
            log.trace("{}: appConfig bundle {} = {}", transformerName, fullKey, Sensitive.forLog(fullKey, value));
            return value;
        }

        log.trace("{}: appConfig {} = null", transformerName, key);
        return null;
    }

    protected boolean configured(String key, String type, String value, Boolean defaultValue) {
        return configured(key+"."+type, value, defaultValue);
    }

    protected boolean configured(String key, String value, Boolean defaultValue) {
        String pattern = appConfig(key);
        if(null == pattern || pattern.isEmpty()) {
            if(null == defaultValue) {
                String message = "Required property " + key + " is not specified in " + transformerName + ".properties and has no default value.";
                log.trace(message);
                throw new IllegalArgumentException(message);
            }
            log.trace("{}: No pattern configured for {} = {}. Defaulting to {}.", transformerName, key, Sensitive.forLog(key, value), defaultValue);
            return defaultValue;
        }
        
        boolean result = value.matches(pattern);
        log.trace("{}: {} configured for {} = {}. Returning {}.", transformerName, pattern, key, Sensitive.forLog(key, value), result);
        return result;
    }

    protected boolean configured(RecordHeaders recordHeaders, String key, String type, String value, Boolean defaultValue) {
        return configured(recordHeaders, key+"."+type, value, defaultValue);
    }

    protected boolean configured(RecordHeaders recordHeaders, String key, String value) {
        return configured(recordHeaders, key, value, null);
    }

    protected boolean configured(RecordHeaders recordHeaders, String key, String value, Boolean defaultValue) {
        String pattern = reqConfig(recordHeaders, key);
        if(null == pattern || pattern.isEmpty()) {
            if(null == defaultValue) {
                String message = "Required header " + String.join(" or ", headerPrefixes.stream().map(prefix -> prefix + key).collect(Collectors.toList())) + " is not specified in request and has no default value.";
                log.trace(message);
                throw new IllegalArgumentException(message);
            }
            log.trace("{}: No pattern configured for {} = {}. Defaulting to {}.", transformerName, key, Sensitive.forLog(key, value), defaultValue);
            return defaultValue;
        }
        
        boolean result = value.matches(pattern);
        log.trace("{}: {} configured for {} = {}. Returning {}.", transformerName, pattern, key, Sensitive.forLog(key, value), result);
        return result;
    }

    protected String reqConfig(RecordHeaders recordHeaders, String key) {
        if(!configured(key, "scopes", "request", false)) {
            return appConfig(key);
        }

        String headerKey = key.replaceAll("[^a-zA-Z0-9-]","-");
        for(String prefix : headerPrefixes) {
            String fullKey = prefix+headerKey;
            Header header = recordHeaders.lastHeader(fullKey);
            if(null == header) {
                log.trace("{}: No header {}", transformerName, fullKey);
                continue;
            }

            String value = Utils.utf8(header.value());
            log.debug("{}: Header {} is {}.", transformerName, fullKey, Sensitive.forLog(fullKey, value));
            return value;
        }

        return appConfig(key);
    }

/*
    protected boolean reqMatches(RecordHeaders recordHeaders, String key) {
		key.matches(transientHeadersPattern)
    }
*/

    protected Header[] headers(Map<String, List<String>> map) {
        Set<String> keys = map.keySet();
        Header[] headers = new Header[keys.size()];
        int headerId = 0;
        for(String key : keys) {
            String value = String.join(",", map.get(key));
            log.debug("{}: header {}={}", transformerName, key, Sensitive.mask(key, value));
            headers[headerId++] = new RecordHeader(key, value.getBytes());
        }
        return headers;
    }

    protected void setHeader(RecordHeaders recordHeaders, String key, String value) {
        recordHeaders.remove(key);
        recordHeaders.add(key, value.getBytes());
    }

    /**
     * Builder for a batch that replaces recordBatch, keeping its base offset, producer id/epoch,
     * base sequence, transactional flag, timestamp type and partition leader epoch.
     * Without these the broker loses idempotence and transactions, and consumers lose read_committed filtering.
     * Records must be appended with appendWithOffset(original record offset, record) to keep sequences intact.
     */
    protected static MemoryRecordsBuilder newBatchBuilder(RecordBatch recordBatch, int initialSize) {
        long logAppendTime = recordBatch.timestampType() == TimestampType.LOG_APPEND_TIME ?
            recordBatch.maxTimestamp() : RecordBatch.NO_TIMESTAMP;

        return MemoryRecords.builder(
            ByteBuffer.allocate(initialSize),
            RecordBatch.CURRENT_MAGIC_VALUE,
            Compression.NONE,
            recordBatch.timestampType(),
            recordBatch.baseOffset(),
            logAppendTime,
            recordBatch.producerId(),
            recordBatch.producerEpoch(),
            recordBatch.baseSequence(),
            recordBatch.isTransactional(),
            false,
            recordBatch.partitionLeaderEpoch()
        );
    }

    protected Record newRecord(RecordBatch recordBatch, Record record, Header[] headers, byte[] body) throws IOException {
        return newRecord(recordBatch, record, headers, ByteBuffer.wrap(body));
    }

    protected Record newRecord(RecordBatch recordBatch, Record record, Header[] headers, ByteBuffer body) throws IOException {
        ByteBufferOutputStream out = new ByteBufferOutputStream(1024);
        // Zero timestamp delta over the record's own timestamp; a delta over NO_TIMESTAMP (-1) shifts it by 1ms.
        DefaultRecord.writeTo(
            new DataOutputStream(out),
            (int)record.offset(),
            0L,
            record.key(),
            body,
            headers
        );
        ByteBuffer buffer = out.buffer();
        buffer.flip();

        DefaultRecord newRecord = DefaultRecord.readFrom(
            buffer,
            recordBatch.baseOffset(),
            record.timestamp(),
            recordBatch.baseSequence(),
            null
        );

        log.debug("{}: newRecord {}", transformerName, newRecord);
        return newRecord;
    }
}

