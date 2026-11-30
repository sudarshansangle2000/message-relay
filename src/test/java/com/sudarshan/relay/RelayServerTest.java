package com.sudarshan.relay;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

// end-to-end tests: a real server on a free port, real sockets, short timeouts
@Timeout(10)
class RelayServerTest {

    private RelayServer server;
    private final List<TestClient> clients = new ArrayList<>();

    @BeforeEach
    void startServer() throws IOException {
        // port 0 = pick any free port; small limits so tests can hit them quickly
        server = new RelayServer(new Config(0, 20, 50, 3, 50, 200, 100, 5_000));
        server.start();
    }

    @AfterEach
    void stopServer() {
        clients.forEach(TestClient::close);
        server.stop();
    }

    private TestClient connect() throws IOException {
        TestClient c = new TestClient(server.getPort());
        clients.add(c);
        return c;
    }

    private TestClient registered(String name) throws IOException {
        TestClient c = connect();
        assertEquals("OK REGISTERED " + name, c.call("REGISTER " + name));
        return c;
    }

    @Test
    void sendDeliverAndAck() throws IOException {
        TestClient alice = registered("alice");
        TestClient bob = registered("bob");

        assertEquals("OK ACCEPTED m1", alice.call("SEND m1 bob hello bob"));
        assertEquals("DELIVER m1 alice hello bob", bob.read());
        assertEquals("OK ACKED m1", bob.call("ACK m1"));
    }

    @Test
    void offlineMessagesArriveOnReconnect() throws IOException {
        TestClient bob = registered("bob");
        bob.close();
        TestClient alice = registered("alice");

        assertEquals("OK ACCEPTED m1", alice.call("SEND m1 bob first"));
        assertEquals("OK ACCEPTED m2", alice.call("SEND m2 bob second"));

        TestClient bobAgain = registered("bob");
        assertEquals("DELIVER m1 alice first", bobAgain.read());
        assertEquals("DELIVER m2 alice second", bobAgain.read());
    }

    @Test
    void unackedMessageIsRedeliveredButAckedOneIsNot() throws IOException {
        TestClient alice = registered("alice");
        TestClient bob = registered("bob");
        alice.call("SEND m1 bob keep me");
        alice.call("SEND m2 bob ack me");
        assertEquals("DELIVER m1 alice keep me", bob.read());
        assertEquals("DELIVER m2 alice ack me", bob.read());
        assertEquals("OK ACKED m2", bob.call("ACK m2"));
        bob.close(); // m1 was never acked

        TestClient bobAgain = registered("bob");
        assertEquals("DELIVER m1 alice keep me", bobAgain.read());
        assertEquals("PONG", bobAgain.call("PING")); // nothing else was waiting
    }

    @Test
    void duplicateSendsAndStaleAcksAreHandled() throws IOException {
        TestClient alice = registered("alice");
        TestClient bob = registered("bob");

        assertEquals("OK ACCEPTED m1", alice.call("SEND m1 bob once"));
        bob.read();
        assertEquals("OK DUPLICATE m1", alice.call("SEND m1 bob once"));
        assertEquals("OK ACKED m1", bob.call("ACK m1"));
        assertTrue(bob.call("ACK m1").startsWith("ERR UNKNOWN_MESSAGE"));
        assertTrue(alice.call("ACK m1").startsWith("ERR UNKNOWN_MESSAGE")); // not alice's message
    }

    @Test
    void limitsAreEnforced() throws IOException {
        registered("bob").close();
        TestClient alice = registered("alice");

        assertTrue(alice.call("SEND big bob " + "x".repeat(51)).startsWith("ERR TOO_LARGE"));
        alice.call("SEND m1 bob a");
        alice.call("SEND m2 bob b");
        alice.call("SEND m3 bob c");
        assertTrue(alice.call("SEND m4 bob d").startsWith("ERR MAILBOX_FULL"));
    }

    @Test
    void invalidInputGetsAClearError() throws IOException {
        TestClient c = connect();

        assertTrue(c.call("SEND m1 bob hi").startsWith("ERR NOT_REGISTERED"));
        assertTrue(c.call("HELLO").startsWith("ERR BAD_COMMAND"));
        assertTrue(c.call("REGISTER bad name!").startsWith("ERR BAD_NAME"));
        assertEquals("OK REGISTERED carol", c.call("REGISTER carol"));
        assertTrue(c.call("SEND m1 nobody hi").startsWith("ERR UNKNOWN_RECIPIENT"));
        assertTrue(c.call("SEND m1").startsWith("ERR BAD_COMMAND"));
    }

    @Test
    void overlongLineClosesOnlyThatConnection() throws IOException {
        TestClient bad = connect();
        TestClient good = registered("good");

        bad.send("x".repeat(300));

        // the server replies with an error and closes the connection; depending on timing
        // the close can reach the client before the error line, so both outcomes are fine
        String reply = bad.readOrNull();
        assertTrue(reply == null || reply.startsWith("ERR LINE_TOO_LONG"), "got: " + reply);
        assertNull(bad.readOrNull());
        assertEquals("PONG", good.call("PING")); // other clients are unaffected
    }

    @Test
    void slowClientDoesNotBlockOthers() throws IOException {
        TestClient slow = registered("slow"); // never reads its socket
        TestClient alice = registered("alice");
        TestClient bob = registered("bob");

        for (int i = 0; i < 3; i++) {
            alice.call("SEND s" + i + " slow " + "y".repeat(40));
        }
        long start = System.nanoTime();
        assertEquals("OK ACCEPTED m1", alice.call("SEND m1 bob still fast"));
        assertEquals("DELIVER m1 alice still fast", bob.read());
        assertTrue(System.nanoTime() - start < 1_000_000_000L, "delivery took over 1 second");
        assertTrue(slow.isOpen());
    }

    @Test
    void stopClosesClientConnections() throws IOException {
        TestClient alice = registered("alice");

        server.stop();

        assertNull(alice.read());
    }

    // small blocking client used only by the tests
    private static class TestClient {
        private final Socket socket;
        private final BufferedReader in;
        private final PrintWriter out;

        TestClient(int port) throws IOException {
            socket = new Socket("localhost", port);
            socket.setSoTimeout(2_000); // a missing reply fails the test instead of hanging
            in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            out = new PrintWriter(socket.getOutputStream(), true, StandardCharsets.UTF_8);
        }

        String call(String line) throws IOException {
            out.println(line);
            return in.readLine();
        }

        void send(String line) {
            out.println(line);
        }

        String read() throws IOException {
            return in.readLine();
        }

        // returns null if the server closed or reset the connection
        String readOrNull() {
            try {
                return in.readLine();
            } catch (IOException e) {
                return null;
            }
        }

        boolean isOpen() {
            return !socket.isClosed();
        }

        void close() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // already closed
            }
        }
    }
}
