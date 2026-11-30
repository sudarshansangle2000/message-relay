package com.sudarshan.relay;

// one message moving through the relay and all are final
public record Message(String id, String from, String to, String body) {
}