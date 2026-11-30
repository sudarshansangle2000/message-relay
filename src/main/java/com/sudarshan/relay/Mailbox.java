package com.sudarshan.relay;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// holds messages for one client name, even while that client is offline
public class Mailbox {

    public enum AddResult { ACCEPTED, DUPLICATE, FULL }

    private final int maxSize;
    private final Deque<Message> pending = new ArrayDeque<>();          // not sent yet
    private final Map<String, Message> unacked = new LinkedHashMap<>(); // sent, waiting for ACK

    public Mailbox(int maxSize) {
        this.maxSize = maxSize;
    }


    public synchronized AddResult add(Message msg) {
        if (unacked.containsKey(msg.id()) || pendingHas(msg.id())) {
            return AddResult.DUPLICATE;
        }
        if (size() >= maxSize) {
            return AddResult.FULL;
        }
        pending.addLast(msg);
        return AddResult.ACCEPTED;
    }


    // moves everything waiting into "unacked" and returns it, oldest first
    public synchronized List<Message> takePending() {
        List<Message> out = new ArrayList<>();
        while (!pending.isEmpty()) {
            Message msg = pending.pollFirst();
            unacked.put(msg.id(), msg);
            out.add(msg);
        }
        return out;
    }


    // client disconnected: put unacked messages back at the front, keeping order
    public synchronized void returnUnacked() {
        List<Message> back = new ArrayList<>(unacked.values());
        unacked.clear();
        for (int i = back.size() - 1; i >= 0; i--) {
            pending.addFirst(back.get(i));
        }
    }


    // true if this id was waiting for an ACK, false if unknown or already acked
    public synchronized boolean ack(String msgId) {
        return unacked.remove(msgId) != null;
    }

    // how many messages this mailbox holds right now
    public synchronized int size() {
        return pending.size() + unacked.size();
    }

    private boolean pendingHas(String msgId) {
        for (Message m : pending) {
            if (m.id().equals(msgId)) {
                return true;
            }
        }
        return false;
    }
}