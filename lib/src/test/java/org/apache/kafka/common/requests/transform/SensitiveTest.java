package org.apache.kafka.common.requests.transform;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.Test;

public class SensitiveTest {
    @Test
    public void credentialsAreSensitiveAndTheRestIsNot() {
        for (String name : Arrays.asList("Authorization", "authorization", "Proxy-Authorization", "Cookie", "Set-Cookie",
                "x-api-key", "X-API-KEY", "api_key", "apikey", "x-amz-security-token", "client-secret", "password", "x-session-id")) {
            assertTrue(name, Sensitive.isSensitive(name));
        }
        for (String name : Arrays.asList("content-lake-api-txn-id", "cl-api-public-url", "cl-brk-id", "kafka.KEY", "rec-id",
                "x-b3-traceid", "Content-Type", "cl-api-last-checkout")) {
            assertFalse(name, Sensitive.isSensitive(name));
        }
        assertFalse(Sensitive.isSensitive(null));
    }

    @Test
    public void maskHidesOnlySensitiveValues() {
        assertEquals(Sensitive.MASK, Sensitive.mask("Authorization", "Bearer abc.def.ghi"));
        assertEquals("application/json", Sensitive.mask("Content-Type", "application/json"));
        assertEquals(null, Sensitive.mask("Authorization", null));
    }

    @Test
    public void pairsInAConfigStringOrQueryAreMasked() {
        assertEquals("cl-brk-id=blue, x-api-key=***", Sensitive.maskPairs("cl-brk-id=blue, x-api-key=k3y"));
        assertEquals("https://lake/checkin?id=1&token=***", Sensitive.maskPairs("https://lake/checkin?id=1&token=t0k"));
        assertEquals("(?i)^(lineage|authorization).*$", Sensitive.maskPairs("(?i)^(lineage|authorization).*$"));
        assertEquals(Sensitive.MASK, Sensitive.forLog("cl-hdr-x-api-key", "k3y"));
        assertEquals("cl-brk-id=blue, x-api-key=***", Sensitive.forLog("content-lake-headers.http", "cl-brk-id=blue, x-api-key=k3y"));
        assertEquals("plain", Sensitive.forLog("uri", "plain"));
    }

    @Test
    public void anEntryThatFailedToParseIsMaskedWholeWhenItNamesASensitiveHeader() {
        assertEquals("x-api-key=***", Sensitive.maskEntry("x-api-key:k3y"));
        assertEquals("x-api-key=***", Sensitive.maskEntry("x-api-key"));
        assertEquals("cl-brk-id", Sensitive.maskEntry("cl-brk-id"));
    }

    @Test
    public void thePatternCanBeReplaced() {
        Pattern only = Sensitive.compile("^x-internal-");
        assertTrue(Sensitive.isSensitive(only, "X-Internal-Auth"));
        assertFalse(Sensitive.isSensitive(only, "Authorization"));
        assertTrue(Sensitive.isSensitive(Sensitive.compile(" "), "Authorization"));   // blank: the default
    }

    @Test
    public void requestAndResponseDumpsMaskSensitiveHeaders() {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        headers.put("cl-api-version", Arrays.asList("1.3.16"));
        headers.put("Authorization", Arrays.asList("Bearer eyJ.abc.def"));
        headers.put("x-api-key", Arrays.asList("k3y"));
        assertEquals("cl-api-version: 1.3.16\nAuthorization: ***\nx-api-key: ***", AbstractHttpRequest.formatHeaders(headers));
    }

    @Test
    public void recordHeaderDumpsMaskSensitiveHeaders() {
        Header[] headers = { new RecordHeader("rec-id", "r1".getBytes()), new RecordHeader("authorization", "Bearer eyJ".getBytes()) };
        assertEquals("  H:rec-id=r1\n  H:authorization=***\n", Utils.toString(headers));
    }
}
