/*
 * The MIT License (MIT)
 *
 * Copyright (c) 2019-2021 University of Wisconsin Board of Regents
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

package io.ocfl.core.extension.storage.layout.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.ocfl.api.exception.OcflExtensionException;
import io.ocfl.core.util.ObjectMappers;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

public class FlatOmitPrefixLayoutConfigTest {

    private final ObjectMapper mapper = ObjectMappers.defaultMapper();

    @Test
    public void shouldSerializeExtensionName() throws Exception {
        var config = new FlatOmitPrefixLayoutConfig().setDelimiter(":");

        JsonNode json = mapper.readTree(mapper.writeValueAsBytes(config));

        assertEquals(
                "0006-flat-omit-prefix-storage-layout",
                json.get("extensionName").asText());
        assertEquals(":", json.get("delimiter").asText());
    }

    @Test
    public void shouldDeserializeConfigWithExtensionName() throws Exception {
        var json = "{\"extensionName\":\"0006-flat-omit-prefix-storage-layout\",\"delimiter\":\":\"}";

        var config = mapper.readValue(json.getBytes(StandardCharsets.UTF_8), FlatOmitPrefixLayoutConfig.class);

        assertEquals(":", config.getDelimiter());
    }

    @Test
    public void shouldRejectMismatchedExtensionName() {
        var json = "{\"extensionName\":\"0007-n-tuple-omit-prefix-storage-layout\",\"delimiter\":\":\"}";

        var exception = assertThrows(
                JsonMappingException.class,
                () -> mapper.readValue(json.getBytes(StandardCharsets.UTF_8), FlatOmitPrefixLayoutConfig.class));
        assertTrue(exception.getCause() instanceof OcflExtensionException);
    }
}
