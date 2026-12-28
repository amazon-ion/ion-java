// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package com.amazon.ion;

import static com.amazon.ion.SymbolTable.UNKNOWN_SYMBOL_ID;
import static com.amazon.ion.impl._Private_Utils.newSymbolToken;

import org.junit.Test;



public class SymbolTest
    extends TextTestCase
{

    public static void checkNullSymbol(IonSymbol value)
    {
        assertSame(IonType.SYMBOL, value.getType());
        assertTrue("isNullValue() is false",   value.isNullValue());
        assertNull("stringValue() isn't null", value.stringValue());
        assertNull("symbolValue() isn't null", value.symbolValue());

        try {
            value.getSymbolId();
            fail("Expected NullValueException");
        }
        catch (NullValueException e) { }
    }

    public void modifySymbol(IonSymbol value)
    {
        String modValue = "sweet!";

        // Make sure the test case isn't starting in the desired state.
        assertFalse(modValue.equals(value.stringValue()));

        value.setValue(modValue);
        checkSymbol(modValue, value);
//        assertTrue(value.intValue() > 0);

        String modValue1 = "dude!";
        value.setValue(modValue1);
        checkSymbol(modValue1, value);
        int sid = value.getSymbolId();

        checkSymbol(modValue1, sid, value);

        value.setValue(null);
        checkNullSymbol(value);
    }



    @Override
    protected String wrap(String ionText)
    {
        return "'" + ionText + "'";
    }


    //=========================================================================
    // Test cases

    @Test
    public void testFactorySymbol()
    {
        IonSymbol value = system().newNullSymbol();
        checkNullSymbol(value);
        modifySymbol(value);

        value = system().newSymbol("hello");
    }

    public void testFactorySymbolWithSid(ValueFactory vf)
    {
        final int sid = 99;
        SymbolToken tok = newSymbolToken((String)null, sid);

        IonSymbol value = vf.newSymbol(tok);
        checkUnknownSymbol(99, value);

        tok = newSymbolToken("text", sid);
        value = vf.newSymbol(tok);
        checkSymbol("text", value);
        assertFalse(value.isNullValue());

        // TODO this needs to be well-defined
//        assertEquals(sid, value.getSymbolId());
    }

    @Test
    public void testFactorySymbolWithSid()
    {
        ValueFactory vf = system();
        testFactorySymbolWithSid(vf);

        IonList list = system().newEmptyList();
        vf = list.add();
        testFactorySymbolWithSid(vf);
    }

    @Test
    public void testNullSymbol()
    {
        IonSymbol value = (IonSymbol) oneValue("null.symbol");
        checkNullSymbol(value);
        assertArrayEquals(new String[0], value.getTypeAnnotations());
        modifySymbol(value);

        value = (IonSymbol) oneValue("a::null.symbol");
        checkNullSymbol(value);
        checkAnnotation("a", value);
        modifySymbol(value);
    }


    @Test
    public void testPlusInfinitySymbol()
    {
        system().singleValue("{value:special::'+infinity'}");
    }


    @Test
    public void testSymbols()
    {
        IonSymbol value = (IonSymbol) oneValue("foo");
        checkSymbol("foo", value);
//        assertTrue(value.getSymbolId() > 0);
        modifySymbol(value);

        value = (IonSymbol) oneValue("'foo'");
        checkSymbol("foo", value);
//        assertTrue(value.getSymbolId() > 0);
        modifySymbol(value);

        value = (IonSymbol) oneValue("'foo bar'");
        checkSymbol("foo bar", value);
//        assertTrue(value.getSymbolId() > 0);
        modifySymbol(value);
    }

    @Test
    public void testEmptySymbol()
    {
        IonSymbol value = (IonSymbol) oneValue("''");
        checkSymbol("", value);
        modifySymbol(value);
    }

    @Test
    public void testSyntheticSymbols()
    {
        String symText = "$ion_symbol_table::{imports:[{name:\"foo\", version: 1, max_id: 315}]} $324";
        IonSymbol value = (IonSymbol) oneValue(symText);
        checkUnknownSymbol(324, value);

        IonDatagram dg = loader().load(symText);
        value = (IonSymbol) dg.get(0);
        checkUnknownSymbol(324, value);

        value.removeFromContainer();
        checkUnknownSymbol(324, value);

        value.makeReadOnly();
        checkUnknownSymbol(324, value);
    }


    @Test
    public void testQuotesOnMediumStringBoundary()
    {
        // Double-quote falls on the boundary.
        checkSymbol("KIM 12\" X 12\"", oneValue("'KIM 12\\\" X 12\\\"'"));
    }


    @Test
    public void testCloneNullSymbol()
    {
        // null.symbol
        IonValue original = system().newSymbol((String) null);
        assertTrue("original should be a Ion null value", original.isNullValue());
        testCloneVariants(original);
    }

    @Test
    public void testCloneSymbolWithKnownText()
    {
        //===== known text, known sid =====
        SymbolToken tok = newSymbolToken("some_text", 99);
        IonSymbol original = system().newSymbol(tok);
        assertFalse("original should not be null", original.isNullValue());
        testCloneVariants(original);

        //===== known text, unknown sid =====
        tok = newSymbolToken("some_text", UNKNOWN_SYMBOL_ID);
        original = system().newSymbol(tok);
        assertFalse("original should not be null", original.isNullValue());
        testCloneVariants(original);
    }

    @Test
    public void testSymbolWithEscapedNewline()
    {
        IonSymbol symbol = (IonSymbol) oneValue("'\\\n'");

        checkSymbol("", symbol);
    }

    @Test
    public void testSymbolWithNewline()
    {
        IonSymbol symbol = (IonSymbol) oneValue("'\\n'");

        checkSymbol("\n", symbol);
    }

    @Test(expected = UnsupportedIonVersionException.class)
    public void rejectsUnsupportedVersion_0_0()
    {
        system().singleValue("$ion_0_0");
    }

    @Test(expected = UnsupportedIonVersionException.class)
    public void rejectsUnsupportedVersion_1_1()
    {
        system().singleValue("$ion_1_1");
    }

    @Test(expected = UnsupportedIonVersionException.class)
    public void rejectsUnsupportedVersion_2_0()
    {
        system().singleValue("$ion_2_0");
    }

    @Test(expected = UnsupportedIonVersionException.class)
    public void rejectsUnsupportedVersion_1234_0()
    {
        system().singleValue("$ion_1234_0");
    }

    @Test
    public void quotedVersionMarkerDoesNotResetSymbolTable()
        throws Exception
    {
        String append =
            " $ion_symbol_table::{imports:$ion_symbol_table, symbols:[\"c\"]} $10";
        String symbols = "$ion_symbol_table::{symbols:[\"a\",\"b\"]}";

        IonDatagram dg = values(symbols + " '$ion_1_0'" + append);
        assertEquals(1, dg.size());
        checkSymbol("a", dg.get(0));

        dg = values(symbols + " $2" + append);
        assertEquals(1, dg.size());
        checkSymbol("a", dg.get(0));

        // An unquoted marker is an IVM, so the append has nothing to extend.
        dg = values(symbols + " $ion_1_0" + append);
        assertEquals(1, dg.size());
        checkSymbol("c", dg.get(0));
    }

    @Test
    public void quotedVersionMarkerIsANoOp()
        throws Exception
    {
        assertEquals(0, values("'$ion_1_0'").size());
        assertEquals(0, values("$ion_symbol_table::{symbols:[\"$ion_1_0\"]} $10").size());
    }

    @Test
    public void acceptsQuotedUnsupportedVersion()
    {
        checkSymbol("$ion_0_0", oneValue("'$ion_0_0'"));
        checkSymbol("$ion_1_1", oneValue("'$ion_1_1'"));
        checkSymbol("$ion_2_0", oneValue("'$ion_2_0'"));
        checkSymbol("$ion_1234_0", oneValue("'$ion_1234_0'"));
    }

    @Test
    public void acceptsSidDenotedUnsupportedVersion()
    {
        checkSymbol("$ion_2_0",
                    oneValue("$ion_symbol_table::{symbols:[\"$ion_2_0\"]} $10"));
    }
}
