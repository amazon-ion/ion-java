// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package com.amazon.ion.impl;

import com.amazon.ion.IonReader;
import com.amazon.ion.IonSystem;
import com.amazon.ion.system.IonSystemBuilder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The text reader accepts every Ion whitespace character wherever it accepts a space. */
public class IonReaderTextWhitespaceTest {

    private static final IonSystem SYSTEM = IonSystemBuilder.standard().build();

    /** Tab, vertical tab, form feed, line feed and carriage return. */
    private static final String WHITESPACE = "\t\u000B\f\n\r";

    @ParameterizedTest
    @ValueSource(strings = {
        " 1 2 ",
        "0x1F 0b10 1.5 1e3 -1 2020-01-01 2020-01-01T00:00Z ",
        "+inf -inf nan ",
        "abc true null null.int 'a' \"a\" '''a''' '''b''' ",
        "[ 1 , 2 ] ( a 1 + b ) { a : 1 , 'b' : 2 , \"c\" : 3 } ",
        "a :: b :: 1 ",
        "(null .int) ",
        "{{ aG Vs bG8= }} {{ \"clob\" }} {{ '''clob''' '''clob''' }} ",
    })
    public void whitespaceReadsLikeASpace(String text) throws IOException {
        for (char c : WHITESPACE.toCharArray()) {
            String withWhitespace = text.replace(' ', c);
            String message = String.format("U+%04X in %s", (int) c, text);
            assertEquals(SYSTEM.getLoader().load(text), SYSTEM.getLoader().load(withWhitespace), message);
            assertEquals(countValues(text), countValues(withWhitespace), message);
        }
    }

    /** Counts the top-level values, skipping each one instead of reading it. */
    private static int countValues(String text) throws IOException {
        int count = 0;
        try (IonReader reader = SYSTEM.newReader(text)) {
            while (reader.next() != null) count++;
        }
        return count;
    }
}
