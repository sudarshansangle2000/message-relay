package com.sudarshan.relay;

// all limits in one place, so they are easy to find and change
public record Config(
        int port,
        int maxClients,        // open connections at the same time
        int maxNames,          // registered names (one mailbox each)
        int maxMailboxSize,    // messages stored per name
        int maxBodyLength,     // characters in one message body
        int maxLineLength,     // characters in one protocol line
        int outboxSize,        // lines waiting to be written to one slow client
        int idleTimeoutMs) {   // close a connection that sends nothing for this long

    public static Config defaults(int port) {
        return new Config(port, 100, 1000, 100, 1000, 2048, 100, 300_000);
    }
}