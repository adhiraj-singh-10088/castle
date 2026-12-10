package com.castle.network;

/**
 * Prints bytes so a human can see them. Not clever, but you will read these dumps for the next
 * two weeks, so it is worth having one that lines up.
 */
public final class HexDump {

    private HexDump() {
    }

    /** 16 bytes per line: offset, hex, then ASCII where printable. */
    public static void print(byte[] bytes) {
        for (int offset = 0; offset < bytes.length; offset += 16) {
            StringBuilder hex = new StringBuilder();
            StringBuilder ascii = new StringBuilder();

            int end = Math.min(offset + 16, bytes.length);
            for (int i = offset; i < end; i++) {
                int b = bytes[i] & 0xFF;
                hex.append(String.format("%02x ", b));
                ascii.append(b >= 0x20 && b < 0x7F ? (char) b : '.');
            }
            // pad the hex column so the ASCII block starts in the same place on short lines
            for (int i = end; i < offset + 16; i++) {
                hex.append("   ");
            }
            System.out.printf("  %04x  %s |%s|%n", offset, hex, ascii);
        }
    }

    /** One-line form, for tests and tight logs. */
    public static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 3);
        for (byte b : bytes) {
            sb.append(String.format("%02x ", b));
        }
        return sb.toString().trim();
    }
}
