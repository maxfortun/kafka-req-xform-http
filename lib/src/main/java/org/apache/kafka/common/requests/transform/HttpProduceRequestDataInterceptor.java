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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.Record;
import org.apache.kafka.common.record.RecordBatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HTTP interceptor for produce requests. Makes HTTP calls to transform records
 * and returns per-partition errors instead of throwing exceptions that close connections.
 */
public class HttpProduceRequestDataInterceptor extends AbstractProduceRequestDataInterceptor {
    private static final Logger log = LoggerFactory.getLogger(HttpProduceRequestDataInterceptor.class);

    private static final String brokerHostname = System.getenv("HOSTNAME");

    private final String persistentHeadersPattern;
    private final String envHeadersPattern;
    private final String logKeyHeaderName;

    // Retry tracking
    private final String retryTxnIdHeader;
    private final int retryMaxAttempts;
    private final RetryTracker retryTracker;

    // Error handling configuration
    private final String defaultOnException;
    private final Errors retriableError;
    private final Errors nonRetriableError;
    // HTTP statuses the producer must not retry (a blank pattern: none)
    private final Pattern nonRetriableStatus;

    public HttpProduceRequestDataInterceptor(String transformerName) throws Exception {
        super(transformerName);

        persistentHeadersPattern = appConfig("headers.persistentPattern");
        envHeadersPattern = appConfig("headers.envPattern");
        logKeyHeaderName = appConfig("headers.logKey");

        // Retry tracking config
        retryTxnIdHeader = appConfig("retry.txnIdHeader");
        if (null != retryTxnIdHeader && !retryTxnIdHeader.isBlank()) {
            retryMaxAttempts = Integer.parseInt(appConfig("retry.maxAttempts", "3"));
            long retryTtlMs = Long.parseLong(appConfig("retry.ttlMs", "120000"));
            int retryMaxEntries = Integer.parseInt(appConfig("retry.maxEntries", "100000"));
            long cleanupIntervalMs = Long.parseLong(appConfig("retry.cleanupIntervalMs", "10000"));
            retryTracker = new RetryTracker(transformerName, retryTtlMs, retryMaxEntries, cleanupIntervalMs);
            log.info("{}: retry tracking enabled, txnIdHeader={}, maxAttempts={}", transformerName, retryTxnIdHeader, retryMaxAttempts);
        } else {
            retryMaxAttempts = 0;
            retryTracker = null;
        }

        // Error handling config
        defaultOnException = appConfig("onException", "error");

        // Configure which error codes to use
        String retriableErrorName = appConfig("error.retriable", "REQUEST_TIMED_OUT");
        retriableError = Errors.valueOf(retriableErrorName);

        String nonRetriableErrorName = appConfig("error.nonRetriable", "INVALID_RECORD");
        nonRetriableError = Errors.valueOf(nonRetriableErrorName);

        // A 4xx says the record itself is wrong, and retrying it can't help; except 401 and 403 (credentials), 408 and 429
        String nonRetriableStatusPattern = appConfig("error.nonRetriableStatus", "^4(?!01|03|08|29)\\d\\d$");
        nonRetriableStatus = null == nonRetriableStatusPattern || nonRetriableStatusPattern.isBlank()
            ? null : Pattern.compile(nonRetriableStatusPattern);
    }

    /** Whether e (or a cause) is an HTTP answer whose status matches error.nonRetriableStatus. */
    boolean isNonRetriable(Throwable e) {
        if (null == nonRetriableStatus) {
            return false;
        }
        for (Throwable t = e; null != t; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof HttpResponseException) {
                return nonRetriableStatus.matcher(String.valueOf(((HttpResponseException) t).httpResponse().statusCode())).find();
            }
        }
        return false;
    }

    @Override
    protected Record intercept(
        ProduceRequestData.TopicProduceData topicProduceData,
        ProduceRequestData.PartitionProduceData partitionProduceData,
        RecordBatch recordBatch,
        Record record,
        RecordHeaders recordHeaders,
        short version
    ) throws Exception {
        Date inDate = new Date();
        String logKey = logKeyFromRecord(record, recordHeaders);

        try {
            log.debug("{}: start {} {} {} {}", transformerName, topicProduceData.name(), partitionProduceData.index(), record.offset(), logKey);

            Record transformed = interceptImpl(
                topicProduceData,
                partitionProduceData,
                recordBatch,
                record,
                recordHeaders,
                version
            );

            Date outDate = new Date();
            long runTime = outDate.getTime() - inDate.getTime();

            log.info("{}: ok {} {} {} {} {}", transformerName, topicProduceData.name(), partitionProduceData.index(), record.offset(), logKey, runTime);

            // Clear retry tracking on success
            if (null != retryTracker) {
                String txnId = getTxnId(recordHeaders);
                if (null != txnId) {
                    retryTracker.clear(txnId);
                }
            }

            return transformed;

        } catch (Exception e) {
            Date outDate = new Date();
            long runTime = outDate.getTime() - inDate.getTime();
            log.warn("{}: error {} {} {} {} {}", transformerName, topicProduceData.name(), partitionProduceData.index(), record.offset(), logKey, runTime, e);

            String onException = reqConfig(recordHeaders, "onException");
            if (onException == null) {
                onException = defaultOnException;
            }

            // Handle original - return unchanged record
            if ("original".equalsIgnoreCase(onException)) {
                log.debug("{}: onException=original, returning original record", transformerName);
                return record;
            }

            // Handle headers - return record with error headers
            if ("headers".equalsIgnoreCase(onException)) {
                log.debug("{}: onException=headers, returning record with error headers", transformerName);
                addErrorHeaders(recordHeaders, e);
                return newRecord(recordBatch, record, recordHeaders.toArray(), record.value());
            }

            // Handle DLQ - return record with DLQ routing header
            if ("dlq".equalsIgnoreCase(onException)) {
                log.debug("{}: onException=dlq, routing record to dead-letter queue", transformerName);
                addErrorHeaders(recordHeaders, e);
                String dlqTopic = reqConfig(recordHeaders, "onException.dlqTopic");
                if (dlqTopic == null || dlqTopic.isEmpty()) {
                    dlqTopic = "__{topic-name}-dlq";
                }
                dlqTopic = dlqTopic.replace("{topic-name}", topicProduceData.name());

                recordHeaders.remove(headerPrefix + "dlq-topic");
                recordHeaders.add(headerPrefix + "dlq-topic", dlqTopic.getBytes(StandardCharsets.UTF_8));
                recordHeaders.remove(headerPrefix + "original-topic");
                recordHeaders.add(headerPrefix + "original-topic", topicProduceData.name().getBytes(StandardCharsets.UTF_8));
                return newRecord(recordBatch, record, recordHeaders.toArray(), record.value());
            }

            // Handle error - return a partition error (this is the new behavior!)
            boolean nonRetriable = isNonRetriable(e);
            if ("error".equalsIgnoreCase(onException)) {
                // A non-retriable answer fails the producer at once: no retry counting, no DLQ
                if (nonRetriable) {
                    if (null != retryTracker) {
                        String txnId = getTxnId(recordHeaders);
                        if (null != txnId) {
                            retryTracker.clear(txnId);
                        }
                    }
                    throw new PartitionErrorException(nonRetriableError, "HTTP call failed: " + e.getMessage(), e);
                }

                // Check retry tracking first
                if (null != retryTracker) {
                    String txnId = getTxnId(recordHeaders);
                    if (null != txnId) {
                        int attempts = retryTracker.recordFailure(txnId);
                        if (attempts >= retryMaxAttempts) {
                            // Max retries exceeded - route to DLQ instead of error
                            log.warn("{}: retry limit reached ({}/{}), routing to DLQ for txnId={}",
                                transformerName, attempts, retryMaxAttempts, txnId);
                            retryTracker.clear(txnId);
                            addErrorHeaders(recordHeaders, e);
                            recordHeaders.remove(headerPrefix + "retry-attempts");
                            recordHeaders.add(headerPrefix + "retry-attempts", String.valueOf(attempts).getBytes(StandardCharsets.UTF_8));

                            String dlqTopic = reqConfig(recordHeaders, "onException.dlqTopic");
                            if (dlqTopic == null || dlqTopic.isEmpty()) {
                                dlqTopic = "__{topic-name}-dlq";
                            }
                            dlqTopic = dlqTopic.replace("{topic-name}", topicProduceData.name());

                            recordHeaders.remove(headerPrefix + "dlq-topic");
                            recordHeaders.add(headerPrefix + "dlq-topic", dlqTopic.getBytes(StandardCharsets.UTF_8));
                            recordHeaders.remove(headerPrefix + "original-topic");
                            recordHeaders.add(headerPrefix + "original-topic", topicProduceData.name().getBytes(StandardCharsets.UTF_8));
                            return newRecord(recordBatch, record, recordHeaders.toArray(), record.value());
                        } else {
                            log.info("{}: attempt {}/{} for txnId={}, returning retriable error",
                                transformerName, attempts, retryMaxAttempts, txnId);
                        }
                    }
                }

                // Return a retriable error - producer will retry but connection stays open
                throw new PartitionErrorException(retriableError, "HTTP call failed: " + e.getMessage(), e);
            }

            // Default: throw partition error
            throw new PartitionErrorException(nonRetriable ? nonRetriableError : retriableError, "HTTP call failed: " + e.getMessage(), e);
        }
    }

    private String getTxnId(RecordHeaders recordHeaders) {
        if (null == retryTxnIdHeader) {
            return null;
        }
        Header header = recordHeaders.lastHeader(retryTxnIdHeader);
        if (null == header) {
            for (Header h : recordHeaders) {
                if (retryTxnIdHeader.equalsIgnoreCase(h.key())) {
                    header = h;
                }
            }
        }
        return null == header ? null : Utils.utf8(header.value());
    }

    private String findOriginalHeaderName(Header[] headers, String headerName) {
        for (Header header : headers) {
            if (header.key().equalsIgnoreCase(headerName)) {
                return header.key();
            }
        }
        return null;
    }

    private String logKeyFromRecord(Record record, RecordHeaders recordHeaders) {
        String logKey = "";
        String recordKey = Utils.utf8(record.key());
        if (null != recordKey) {
            logKey += "k:" + recordKey;
        }

        if (null != logKeyHeaderName) {
            Header header = recordHeaders.lastHeader(logKeyHeaderName);
            if (null != header) {
                String headerKey = Utils.utf8(header.value());
                if (null != headerKey && !headerKey.isEmpty()) {
                    if (!logKey.isEmpty()) {
                        logKey += "-";
                    }
                    logKey += "h:" + logKeyHeaderName + ":" + headerKey;
                }
            }
        }

        return logKey;
    }

    private void addErrorHeaders(RecordHeaders recordHeaders, Exception e) {
        recordHeaders.remove(headerPrefix + "error");
        recordHeaders.remove(headerPrefix + "error-class");
        recordHeaders.remove(headerPrefix + "error-message");
        recordHeaders.add(headerPrefix + "error", "true".getBytes(StandardCharsets.UTF_8));
        recordHeaders.add(headerPrefix + "error-class", e.getClass().getName().getBytes(StandardCharsets.UTF_8));
        if (e.getMessage() != null) {
            recordHeaders.add(headerPrefix + "error-message", e.getMessage().getBytes(StandardCharsets.UTF_8));
        }
    }

    protected Record interceptImpl(
        ProduceRequestData.TopicProduceData topicProduceData,
        ProduceRequestData.PartitionProduceData partitionProduceData,
        RecordBatch recordBatch,
        Record record,
        RecordHeaders recordHeaders,
        short version
    ) throws Exception {

        if (configured(recordHeaders, "enable", "false")) {
            Header[] headers = Arrays.stream(recordHeaders.toArray())
                .filter(header -> {
                    String key = header.key();
                    String value = Utils.utf8(header.value());

                    if (key.matches(headerPrefixPattern)) {
                        log.debug("{}: request header {}={} not added to request, matches headerPrefixPattern {}", transformerName, key, Sensitive.mask(key, value), headerPrefixPattern);
                        return false;
                    }

                    log.debug("{}: request header {}={} added to request, doesn't match headerPrefixPattern {}", transformerName, key, Sensitive.mask(key, value), headerPrefixPattern);
                    return true;
                })
                .toArray(Header[]::new);
            return newRecord(recordBatch, record, headers, record.value());
        }

        Date inDate = new Date();

        AbstractHttpClient httpClient = HttpClients.getHttpClient(recordHeaders, this);
        AbstractHttpRequest httpRequest = httpClient.newHttpRequest(reqConfig(recordHeaders, "uri"));

        Map<String, List<String>> resHeadersMap = new HashMap<>();
        Map<String, List<String>> origHeadersMap = new HashMap<>();

        for (Header header : record.headers()) {
            String key = header.key();
            String value = Utils.utf8(header.value());

            if (key.matches(headerPrefixPattern)) {
                log.debug("{}: request header {}={} not added to request, matches headerPrefixPattern {}", transformerName, key, Sensitive.mask(key, value), headerPrefixPattern);
                continue;
            }

            if (null == persistentHeadersPattern || key.matches(persistentHeadersPattern)) {
                try {
                    origHeadersMap.put(key, Arrays.asList(value));
                    httpRequest.header(key, value);
                    log.debug("{}: persistent header {}={} added to request, matches headers.persistentPattern {}", transformerName, key, Sensitive.mask(key, value), persistentHeadersPattern);
                } catch (java.lang.IllegalArgumentException e) {
                    log.debug("{}: persistent header {}={} not added to request", transformerName, key, Sensitive.mask(key, value), e);
                }
            } else {
                log.debug("{}: persistent header {}={} not added to request, doesn't match pattern headers.persistentPattern {}", transformerName, key, Sensitive.mask(key, value), persistentHeadersPattern);
            }

            String transientHeadersPattern = reqConfig(recordHeaders, "headers.transientPattern");
            if (null != transientHeadersPattern && key.matches(transientHeadersPattern)) {
                resHeadersMap.put(key, Arrays.asList(value));
                log.debug("{}: transient header {}={} added to response, matches headers.transientPattern {}", transformerName, key, Sensitive.mask(key, value), transientHeadersPattern);
            } else {
                log.debug("{}: transient header {}={} not added to response, doesn't match headers.transientPattern {}", transformerName, key, Sensitive.mask(key, value), transientHeadersPattern);
            }
        }

        httpRequest.header(headerPrefix + "hostname", brokerHostname);
        httpRequest.header(headerPrefix + "topic-name", topicProduceData.name());
        httpRequest.header(headerPrefix + "partition-index", String.valueOf(partitionProduceData.index()));
        httpRequest.header(headerPrefix + "record-offset", String.valueOf(record.offset()));

        String httpHeadersString = reqConfig(recordHeaders, "headers.http");
        if (null != httpHeadersString) {
            String[] httpHeadersStrings = httpHeadersString.split("[,\\s]+");
            for (String httpHeaderString : httpHeadersStrings) {
                try {
                    String[] tokens = httpHeaderString.split("\\s*=\\s*");
                    httpRequest.header(tokens[0], tokens[1]);
                } catch (Exception e) {
                    log.warn("{}", Sensitive.maskEntry(httpHeaderString), e);
                }
            }
        }

        String recordKey = Utils.utf8(record.key());
        if (null != recordKey) {
            String recordKeyHeaderName = reqConfig(recordHeaders, "headers.recordKey");
            if (null == recordKeyHeaderName) {
                recordKeyHeaderName = "kafka.KEY";
            } else {
                String originalSpelling = findOriginalHeaderName(record.headers(), recordKeyHeaderName);
                if (null != originalSpelling) {
                    recordKeyHeaderName = originalSpelling;
                }
            }
            httpRequest.header(recordKeyHeaderName, recordKey);
        }
        httpRequest.body(recordKey, record.value());

        Date reqDate = new Date();
        httpRequest.header(headerPrefix + "req-time", "" + reqDate.getTime());

        byte[] body = new byte[0];

        if (configured(recordHeaders, "enable-send", "true", true)) {
            HttpResponse httpResponse = httpClient.send(httpRequest);
            log.debug("{}: httpResponse {}", transformerName, httpResponse);
            if (httpResponse.statusCode() != 200) {
                log.warn("{}: httpResponse {}\n{}", transformerName, httpResponse, HttpResponseException.describe(httpResponse));

                String onHttpException = reqConfig(recordHeaders, "httpClient.onException");

                if ("original".equalsIgnoreCase(onHttpException)) {
                    return record;
                }

                if (!"pass-thru".equalsIgnoreCase(onHttpException)) {
                    throw new HttpResponseException(httpResponse);
                }
            }

            resHeadersMap.putAll(httpResponse.headers());
            body = httpResponse.body();
        }

        Date resDate = new Date();
        long reqRunTime = resDate.getTime() - reqDate.getTime();

        // Broker headers should never be returned by the called service.
        resHeadersMap.entrySet().removeIf(entry -> {
            boolean shouldRemove = entry.getKey().matches(headerPrefixPattern);
            if (shouldRemove) {
                log.debug("{}: response header {} not added, matches headerPrefixPattern {}", transformerName, entry.getKey(), headerPrefixPattern);
            }
            return shouldRemove;
        });

        if (configured("headers.res", "hostname", false)) {
            resHeadersMap.put(headerPrefix + "hostname", Arrays.asList(brokerHostname));
        }

        if (null != envHeadersPattern && configured(recordHeaders, "headers.res", "env", false)) {
            System.getenv().entrySet().stream()
                .filter(entry -> {
                    if (entry.getKey().matches(envHeadersPattern)) {
                        log.debug("{}: env header {} added, matches headers.envPattern {}", transformerName, entry.getKey(), envHeadersPattern);
                        return true;
                    }
                    return false;
                })
                .forEach(entry -> resHeadersMap.put(headerPrefix + "env-" + entry.getKey().replaceAll("_", "-"), Arrays.asList(entry.getValue())));
        }

        Date outDate = new Date();
        long runTime = outDate.getTime() - inDate.getTime();

        if (configured("headers.res", "time", false)) {
            resHeadersMap.put(headerPrefix + "in-time", Arrays.asList("" + inDate.getTime()));
            resHeadersMap.put(headerPrefix + "req-time", Arrays.asList("" + reqDate.getTime()));
            resHeadersMap.put(headerPrefix + "res-time", Arrays.asList("" + resDate.getTime()));
            resHeadersMap.put(headerPrefix + "out-time", Arrays.asList("" + outDate.getTime()));
        }

        if (configured("headers.res", "timespan", false)) {
            resHeadersMap.put(headerPrefix + "req-timespan", Arrays.asList("" + reqRunTime));
            resHeadersMap.put(headerPrefix + "run-timespan", Arrays.asList("" + runTime));
        }

        Header[] headers = headers(resHeadersMap);

        log.trace("{}: res body {}", transformerName, body.length, body);
        log.trace("{}: res body String {}", transformerName, body.length, new String(body, StandardCharsets.UTF_8));

        return newRecord(recordBatch, record, headers, body);
    }
}
