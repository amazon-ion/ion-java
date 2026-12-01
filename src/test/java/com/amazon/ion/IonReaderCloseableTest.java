// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package com.amazon.ion;

import com.amazon.ion.system.IonReaderBuilder;
import com.amazon.ion.system.IonSystemBuilder;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;

import static org.junit.Assert.*;

/**
 * Tests that IonReader properly implements Closeable and can be used with try-with-resources.
 */
public class IonReaderCloseableTest {

    @Test
    public void testIonReaderIsCloseable() {
        // Verify that IonReader extends Closeable
        assertTrue("IonReader should extend Closeable", 
                   java.io.Closeable.class.isAssignableFrom(IonReader.class));
    }

    @Test
    public void testIonReaderIsAutoCloseable() {
        // Verify that IonReader extends AutoCloseable (through Closeable)
        assertTrue("IonReader should extend AutoCloseable", 
                   AutoCloseable.class.isAssignableFrom(IonReader.class));
    }

    @Test
    public void testTryWithResourcesWithByteArray() throws IOException {
        byte[] ionData = "hello".getBytes();
        
        // Test that IonReader can be used in try-with-resources
        try (IonReader reader = IonReaderBuilder.standard().build(ionData)) {
            assertNotNull("Reader should not be null", reader);
            // Use the reader
            IonType type = reader.next();
            assertEquals("Should read a symbol", IonType.SYMBOL, type);
            assertEquals("Should read 'hello'", "hello", reader.stringValue());
        } // Reader should be automatically closed here
        
        // Test passes if no exception is thrown
    }

    @Test
    public void testTryWithResourcesWithInputStream() throws IOException {
        byte[] ionData = "world".getBytes();
        InputStream inputStream = new ByteArrayInputStream(ionData);
        
        // Test that IonReader can be used in try-with-resources with InputStream
        try (IonReader reader = IonReaderBuilder.standard().build(inputStream)) {
            assertNotNull("Reader should not be null", reader);
            // Use the reader
            IonType type = reader.next();
            assertEquals("Should read a symbol", IonType.SYMBOL, type);
            assertEquals("Should read 'world'", "world", reader.stringValue());
        } // Reader should be automatically closed here
        
        // Test passes if no exception is thrown
    }

    @Test
    public void testManualClose() throws IOException {
        byte[] ionData = "test".getBytes();
        IonReader reader = IonReaderBuilder.standard().build(ionData);
        
        try {
            assertNotNull("Reader should not be null", reader);
            // Use the reader
            IonType type = reader.next();
            assertEquals("Should read a symbol", IonType.SYMBOL, type);
            assertEquals("Should read 'test'", "test", reader.stringValue());
        } finally {
            // Manually close the reader
            reader.close();
        }
        
        // Test passes if no exception is thrown
    }

    @Test
    public void testCloseWithInputStream() throws IOException {
        byte[] ionData = "closetest".getBytes();
        
        // Create a custom InputStream that tracks if it was closed
        class TrackingInputStream extends ByteArrayInputStream {
            private boolean closed = false;
            
            public TrackingInputStream(byte[] buf) {
                super(buf);
            }
            
            @Override
            public void close() throws IOException {
                super.close();
                closed = true;
            }
            
            public boolean isClosed() {
                return closed;
            }
        }
        
        TrackingInputStream trackingStream = new TrackingInputStream(ionData);
        
        try (IonReader reader = IonReaderBuilder.standard().build(trackingStream)) {
            // Use the reader
            reader.next();
        } // Reader and underlying stream should be closed here
        
        assertTrue("Underlying InputStream should be closed", trackingStream.isClosed());
    }

    private static void assertAtEndAfterClose(IonReader reader) throws IOException {
        reader.close();
        assertNull("next() after close() should report end of stream", reader.next());
        assertNull("no current value after close()", reader.getType());
    }

    @Test
    public void testTextReaderIsAtEndAfterClose() throws IOException {
        for (String ion : new String[] {"{name:\"test\"}", "{\"name\":\"test\"}", "{'name':\"test\"}", "hello"}) {
            IonReader fromString = IonReaderBuilder.standard().build(ion);
            assertAtEndAfterClose(fromString);

            IonReader fromBytes = IonReaderBuilder.standard().build(ion.getBytes("UTF-8"));
            assertAtEndAfterClose(fromBytes);
        }
    }

    @Test
    public void testTextReaderInsideStructIsAtEndAfterClose() throws IOException {
        IonReader reader = IonReaderBuilder.standard().build("{name:\"test\", other:1}");
        assertEquals(IonType.STRUCT, reader.next());
        reader.stepIn();
        assertEquals(IonType.STRING, reader.next());
        assertAtEndAfterClose(reader);
    }

    @Test
    public void testBinaryReaderIsAtEndAfterClose() throws IOException {
        byte[] binary = IonSystemBuilder.standard().build().getLoader().load("{name:\"test\"}").getBytes();
        IonReader reader = IonReaderBuilder.standard().build(binary);
        assertAtEndAfterClose(reader);
    }

    // Malformed values that the text reader reads back from a save point: lobs and quoted field names.
    private static final String[] MALFORMED_SAVE_POINT_VALUES = {
        "{{invalid_blob}}",
        "{{\"\\q\"}}",
        "{{'''\\q'''}}",
        "{\"\\q\":1}",
        "{'\\q':1}",
        "{a:{{invalid_blob}}}",
        "{a:[{b:{{invalid_blob}}}]}",
        "{id:12345,name:\"x\",items:[{kind:\"k\",type:\"t\",data:{a:{{invalid_blob}}}}]}",
    };

    @Test
    public void testTextReaderClosesAfterMalformedValue() throws IOException {
        IonSystem system = IonSystemBuilder.standard().build();
        for (String ion : MALFORMED_SAVE_POINT_VALUES) {
            byte[] bytes = ion.getBytes("UTF-8");
            String message = null;
            for (IonReader reader : new IonReader[] {
                IonReaderBuilder.standard().build(ion),
                IonReaderBuilder.standard().build(bytes),
            }) {
                try {
                    system.getLoader().load(reader);
                    fail("Expected IonException for " + ion);
                } catch (IonException e) {
                    message = e.getMessage();
                }
                try {
                    reader.close();
                } catch (Throwable t) {
                    throw new AssertionError("close() after the IonException for " + ion + " threw " + t, t);
                }
                assertNull("next() after close() should report end of stream for " + ion, reader.next());
            }

            // singleValue(byte[]) closes its reader in a finally block: the caller must get the value's own
            // IonException, not one thrown by close().
            try {
                system.singleValue(bytes);
                fail("Expected IonException for " + ion);
            } catch (IonException e) {
                assertEquals("IonException from singleValue(byte[]) for " + ion, message, e.getMessage());
            }
        }
    }
}

