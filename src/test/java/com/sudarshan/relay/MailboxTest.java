package com.sudarshan.relay;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

// plain unit tests for the mailbox, no network
class MailboxTest {

    private static Message msg(String id) {
        return new Message(id, "alice", "bob", "body " + id);
    }

    @Test
    void deliversInFifoOrder() {
        Mailbox box = new Mailbox(10);
        box.add(msg("m1"));
        box.add(msg("m2"));
        box.add(msg("m3"));

        List<Message> out = box.takePending();

        assertEquals(List.of("m1", "m2", "m3"), out.stream().map(Message::id).toList());
    }

    @Test
    void rejectsWhenFullAndDetectsDuplicates() {
        Mailbox box = new Mailbox(2);
        assertEquals(Mailbox.AddResult.ACCEPTED, box.add(msg("m1")));
        assertEquals(Mailbox.AddResult.DUPLICATE, box.add(msg("m1")));
        assertEquals(Mailbox.AddResult.ACCEPTED, box.add(msg("m2")));
        assertEquals(Mailbox.AddResult.FULL, box.add(msg("m3")));
    }

    @Test
    void unackedMessagesGoBackToTheFrontInOrder() {
        Mailbox box = new Mailbox(10);
        box.add(msg("m1"));
        box.add(msg("m2"));
        box.takePending();          // m1, m2 delivered but not acked
        box.add(msg("m3"));         // arrives while client is away

        box.returnUnacked();        // client disconnected

        List<Message> out = box.takePending();
        assertEquals(List.of("m1", "m2", "m3"), out.stream().map(Message::id).toList());
    }

    @Test
    void ackRemovesOnlyOnceAndIgnoresUnknownIds() {
        Mailbox box = new Mailbox(10);
        box.add(msg("m1"));
        box.takePending();

        assertTrue(box.ack("m1"));
        assertFalse(box.ack("m1"));     // repeated ack
        assertFalse(box.ack("nope"));   // stale or unknown ack
        assertEquals(0, box.size());
    }

    @Test
    void concurrentAddsAreNotLost() throws InterruptedException {
        Mailbox box = new Mailbox(1000);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (int t = 0; t < 8; t++) {
            int thread = t;
            pool.submit(() -> {
                for (int i = 0; i < 50; i++) {
                    box.add(msg("t" + thread + "-" + i));
                }
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(400, box.size());
    }
}
