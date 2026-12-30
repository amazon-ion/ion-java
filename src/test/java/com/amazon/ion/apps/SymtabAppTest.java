// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0
package com.amazon.ion.apps;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class SymtabAppTest
{
    @Test
    public void versionOptionConsumesTheFollowingArgument()
    {
        String[] args = { "--name", "symbols", "--version", "1", "file.ion" };

        assertEquals(4, new SymtabApp().processOptions(args));
    }

    @Test
    public void versionOptionRejectsVersionsBelowOne()
    {
        String[] args = { "--version", "0", "file.ion" };

        RuntimeException e = assertThrows(RuntimeException.class, () -> new SymtabApp().processOptions(args));
        assertEquals("Version must be at least 1", e.getMessage());
    }

    @Test
    public void versionOptionRejectsUnimplementedVersions()
    {
        String[] args = { "--version", "2", "file.ion" };

        assertThrows(UnsupportedOperationException.class, () -> new SymtabApp().processOptions(args));
    }
}
