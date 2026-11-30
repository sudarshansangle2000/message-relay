package com.sudarshan.relay;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

// one connected client: reads its commands and writes replies
public class ClientHandler implements Runnable {

    private static final String CLOSE = "\u0000close"; // tells the writer thread to stop

    private final Socket socket;
    private final RelayServer server;
    private final Config config;
    private final BlockingQueue<String> outbox;
    private String clientName;   // null until REGISTER
    private Mailbox mailbox;
    private volatile boolean closed;

    ClientHandler(Socket socket, RelayServer server, Config config) {
        this.socket = socket;
        this.server = server;
        this.config = config;
        this.outbox = new ArrayBlockingQueue<>(config.outboxSize());
    }


    @Override
    public void run() {
        Thread writer = Thread.ofVirtual().start(this::writeLoop);
        try {
            socket.setSoTimeout(config.idleTimeoutMs());
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String line;
            while (!closed && (line = readLine(in)) != null) {
                handle(line);
            }
        } catch (LineTooLongException e) {
            send("ERR LINE_TOO_LONG max " + config.maxLineLength() + " characters");
        } catch (SocketTimeoutException e) {
            send("ERR TIMEOUT no activity");
        } catch (IOException e) {
            // client dropped the connection
        } finally {
            close();
            try {
                writer.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            closeSocket();
            if (clientName != null) {
                server.unregister(clientName, this);
            }
            server.connectionClosed(this);
        }
    }



    private void handle(String line) {
        String[] parts = line.split(" ", 4); // the body (4th part) may contain spaces
        String command = parts[0].toUpperCase();
        switch (command) {
            case "REGISTER" -> register(parts);
            case "SEND" -> sendMessage(parts);
            case "ACK" -> ack(parts);
            case "PING" -> send("PONG");
            case "QUIT" -> close();
            default -> send("ERR BAD_COMMAND unknown command");
        }
    }


    private void register(String[] parts) {
        if (parts.length != 2 || !isValidName(parts[1])) {
            send("ERR BAD_NAME use REGISTER <name> with letters, digits, - or _ (max 32)");
            return;
        }
        if (clientName != null) {
            send("ERR ALREADY_REGISTERED as " + clientName);
            return;
        }
        Mailbox box = server.register(parts[1], this);
        if (box == null) {
            send("ERR SERVER_FULL too many names");
            return;
        }
        clientName = parts[1];
        // locked so a message arriving at the same moment can't be delivered twice
        synchronized (this) {
            mailbox = box;
            mailbox.returnUnacked(); // delivered to an earlier connection but never acked: send again
            send("OK REGISTERED " + clientName);
            deliverPending();
        }
    }

    private void sendMessage(String[] parts) {
        if (clientName == null) {
            send("ERR NOT_REGISTERED register first");
            return;
        }
        if (parts.length != 4 || !isValidId(parts[1]) || !isValidName(parts[2])) {
            send("ERR BAD_COMMAND use SEND <msgId> <to> <body>");
            return;
        }
        String msgId = parts[1];
        String to = parts[2];
        String body = parts[3];
        if (body.length() > config.maxBodyLength()) {
            send("ERR TOO_LARGE " + msgId + " max " + config.maxBodyLength() + " characters");
            return;
        }
        Mailbox target = server.mailboxFor(to);
        if (target == null) {
            send("ERR UNKNOWN_RECIPIENT " + msgId + " " + to + " has never registered");
            return;
        }
        switch (target.add(new Message(msgId, clientName, to, body))) {
            case ACCEPTED -> {
                send("OK ACCEPTED " + msgId);
                server.deliver(to);
            }
            case DUPLICATE -> send("OK DUPLICATE " + msgId); // already have it, nothing to do
            case FULL -> send("ERR MAILBOX_FULL " + msgId + " " + to);
        }
    }

    private void ack(String[] parts) {
        if (clientName == null) {
            send("ERR NOT_REGISTERED register first");
            return;
        }
        if (parts.length != 2 || !isValidId(parts[1])) {
            send("ERR BAD_COMMAND use ACK <msgId>");
            return;
        }
        if (mailbox.ack(parts[1])) {
            send("OK ACKED " + parts[1]);
        } else {
            send("ERR UNKNOWN_MESSAGE " + parts[1] + " not waiting for ack");
        }
    }

    // called by the server when new messages arrive for this client
    synchronized void deliverPending() {
        if (closed || mailbox == null) {
            return;
        }
        for (Message msg : mailbox.takePending()) {
            send("DELIVER " + msg.id() + " " + msg.from() + " " + msg.body());
        }
    }


    // queue a line for the writer thread; a client that can't keep up is disconnected
    private void send(String line) {
        if (!closed && !outbox.offer(line)) {
            close();
        }
    }

    private void writeLoop() {
        try {
            Writer out = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
            while (true) {
                String line = outbox.take();
                if (line.equals(CLOSE)) {
                    break;
                }
                out.write(line + "\n");
                if (outbox.isEmpty()) {
                    out.flush();
                }
            }
            out.flush();
        } catch (IOException | InterruptedException e) {
            closed = true;
        } finally {
            closeSocket(); // also wakes up the reader if it is waiting for input
        }
    }

    void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (!outbox.offer(CLOSE)) {
            closeSocket(); // outbox full: stop now instead of waiting
        }
    }

    private void closeSocket() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // already closed
        }
    }

    // reads one line, but never more than maxLineLength characters
    private String readLine(BufferedReader in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != -1) {
            if (c == '\n') {
                return sb.toString().strip();
            }
            if (sb.length() >= config.maxLineLength()) {
                throw new LineTooLongException();
            }
            sb.append((char) c);
        }
        return sb.isEmpty() ? null : sb.toString().strip();
    }

    private static boolean isValidName(String s) {
        return s.matches("[A-Za-z0-9_-]{1,32}");
    }

    private static boolean isValidId(String s) {
        return s.matches("[A-Za-z0-9_-]{1,64}");
    }

    private static class LineTooLongException extends IOException {
    }
}