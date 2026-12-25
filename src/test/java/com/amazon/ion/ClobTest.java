// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package com.amazon.ion;


import static com.amazon.ion.impl._Private_Utils.UTF8_CHARSET;

import com.amazon.ion.impl._Private_Utils;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import org.junit.Test;



public class ClobTest
    extends IonTestCase
{
    public static final String SAMPLE_ASCII = "Wow!";
    public static final byte[] SAMPLE_ASCII_AS_UTF8 =
        _Private_Utils.utf8(SAMPLE_ASCII);


    public void checkNullClob(IonClob value)
    {
        assertSame(IonType.CLOB, value.getType());
        assertTrue(value.isNullValue());
        assertNull(value.newInputStream());
        assertNull(value.newReader(UTF8_CHARSET));
        assertNull(value.stringValue(UTF8_CHARSET));

        try
        {
            value.byteSize();
            fail("expected NullValueException");
        }
        catch(NullValueException e)
        {
        }
    }


    /**
     * @param expectedString
     * @param text is ion text for a blob.
     * @throws NullValueException
     * @throws IOException
     */
    private void checkUtf8(String expectedString, String text)
        throws NullValueException, IOException
    {
        IonClob value = (IonClob) oneValue(text);
        checkUtf8(expectedString, value);
    }

    private void checkUtf8(String expectedString, IonClob value)
        throws NullValueException, IOException
    {
        assertSame(IonType.CLOB, value.getType());
        assertFalse(value.isNullValue());

        // TODO byte-based access to clobs
//        byte[] bytes = value.newBytes();
//        assertEquals(expectedBytes.length(), bytes.length);

        InputStream in = value.newInputStream();
        Reader rd = value.newReader(UTF8_CHARSET);

        for (int i = 0; i < expectedString.length(); i++)
        {
            char c = expectedString.charAt(i);
            String msg = "index " + i;

            assertEquals(msg, c, (char) in.read());
            assertEquals(msg, c, (char) rd.read());
        }

        // Make sure streams stay at EOF
        assertEquals("should be at EOF", -1, in.read());
        assertEquals("should be at EOF", -1, in.read());
        assertEquals("should be at EOF", -1, in.read());

        assertEquals("should be at EOF", -1, rd.read());
        assertEquals("should be at EOF", -1, rd.read());
        assertEquals("should be at EOF", -1, rd.read());

        String stringValue = value.stringValue(UTF8_CHARSET);
        assertEquals(expectedString, stringValue);
    }


    public void modifyClob(IonClob value)
        throws Exception
    {
        value.setBytes(SAMPLE_ASCII_AS_UTF8);
        checkUtf8(SAMPLE_ASCII, value);

        value.setBytes(null);
        checkNullClob(value);

        value.setBytes(new byte[]{});
        checkUtf8("", value);
    }


    //=========================================================================
    // Test cases

    @Test
    public void testFactoryClob()
        throws Exception
    {
        IonClob value = system().newNullClob();
        checkNullClob(value);
        modifyClob(value);

        value = system().newClob(null);
        checkNullClob(value);
        modifyClob(value);
    }


    @Test
    public void testNullClob()
        throws Exception
    {
        IonClob value = (IonClob) oneValue("null.clob");
        checkNullClob(value);
        assertArrayEquals(new String[0], value.getTypeAnnotations());

        value = (IonClob) oneValue("a::null.clob");
        checkNullClob(value);
        checkAnnotation("a", value);
    }

    @Test
    public void testEmptyClob()
        throws IOException
    {
        IonClob value = (IonClob) oneValue("{{\"\"}}");
        assertFalse(value.isNullValue());
        checkUtf8("", value);

        // There was once a problem with whitespace between {{ "
        value = (IonClob) oneValue("{{ \"\" }}");
        assertFalse(value.isNullValue());
        checkUtf8("", value);
    }

    @Test
    public void testEmptyClobLongString()
        throws Exception
    {
        IonClob value = (IonClob) oneValue("{{ '''''' }}");
        assertFalse(value.isNullValue());
        checkUtf8("", value);
    }

    @Test
    public void testConcatenatedClob()
        throws Exception
    {
        IonClob value = (IonClob) oneValue("{{ '''a''' \n '''b'''}}");
        assertFalse(value.isNullValue());
        checkUtf8("ab", value);
    }

    @Test
    public void testClobData()
        throws Exception
    {
        checkUtf8("abc", "{{\"abc\"}}");
    }

    @Test
    public void testByteSize()
    {
        IonClob value = system().newNullClob();
        value.setBytes(SAMPLE_ASCII_AS_UTF8);
        assertEquals("unexpected byte size", value.byteSize(),
                     SAMPLE_ASCII_AS_UTF8.length);

        value = system().newClob(SAMPLE_ASCII_AS_UTF8);
        assertEquals("unexpected byte size", value.byteSize(),
                     SAMPLE_ASCII_AS_UTF8.length);
    }

    @Test
    public void testHighUnicodeEscapes()
    {
        badValue("{{\"\\U0000003f\"}}");
    }

    /**
     * Raw control characters are illegal in both clob forms, except for whitespace.
     * Any of them can be written with an escape sequence.
     */
    @Test
    public void testControlCharacters()
        throws Exception
    {
        for (char c = 0; c < 0x20; c++)
        {
            String body = "a" + c + "b";
            String shortClob = "{{\"" + body + "\"}}";
            String longClob = "{{'''" + body + "'''}}";

            if (c == '\t' || c == 0x0B || c == '\f')
            {
                checkUtf8(body, shortClob);
                checkUtf8(body, longClob);
            }
            else
            {
                badValue(shortClob);
                // Raw newlines are allowed in the long form only.
                if (c != '\n' && c != '\r') badValue(longClob);
            }

            checkUtf8(body, String.format("{{\"a\\x%02xb\"}}", (int) c));
        }
    }

    /** An escaped newline is dropped from both clob forms. */
    @Test
    public void testEscapedNewlines()
        throws Exception
    {
        for (String newline : new String[] { "\n", "\r", "\r\n" })
        {
            checkUtf8("ab", "{{\"a\\" + newline + "b\"}}");
            checkUtf8("ab", "{{'''a\\" + newline + "b'''}}");
        }
    }

    @Test
    public void testParseTripleQuoteLoader() {
        @SuppressWarnings("unused")
        IonValue c = oneValue("{aws_id:a, aws_key:b, aes_key:{{'''c'''}}, bucket:d, bucket_suffix:e, flush_timeout:1}");
    }

    // TODO  test use of other encodings
    // TODO test long strings and concatenation
}
