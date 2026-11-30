package com.sudarshan.relay;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class RelayServer {

    private final Config config;
    private final Map<String, Mailbox> mailboxes = new ConcurrentHashMap<>();
    private final Map<String, ClientHandler> online = new ConcurrentHashMap<>();
    private final Set<ClientHandler> connections = ConcurrentHashMap.newKeySet();
    private final AtomicInteger openConnections = new AtomicInteger();
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private ServerSocket serverSocket;
    private volatile boolean running;

    public RelayServer(Config config) {
        this.config = config;
    }



    // binds the port and starts accepting clients in the background
    public void start() throws IOException {
        serverSocket = new ServerSocket(config.port());
        running = true;
        // a normal (non-daemon) thread keeps the JVM alive while we accept clients
        Thread.ofPlatform().name("relay-accept").start(this::acceptLoop);
        System.out.println("relay listening on port " + getPort());
    }

    public int getPort() {
        return serverSocket.getLocalPort();
    }



    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                if (openConnections.incrementAndGet() > config.maxClients()) {
                    openConnections.decrementAndGet();
                    rejectAndClose(socket);
                    continue;
                }
                ClientHandler handler = new ClientHandler(socket, this, config);
                connections.add(handler);
                threads.submit(handler);
            } catch (IOException e) {
                if (running) {
                    System.out.println("accept failed: " + e.getMessage());
                }
            }
        }
    }


    private void rejectAndClose(Socket socket) {
        try (socket) {
            socket.getOutputStream().write("ERR SERVER_FULL too many connections\n".getBytes());
        } catch (IOException ignored) {
            // client is gone anyway
        }
    }



    // returns the mailbox for this name, or null if the name limit is reached
    Mailbox register(String name, ClientHandler handler) {
        Mailbox mailbox = mailboxes.get(name);
        if (mailbox == null) {
            if (mailboxes.size() >= config.maxNames()) {
                return null;
            }
            mailbox = mailboxes.computeIfAbsent(name, n -> new Mailbox(config.maxMailboxSize()));
        }
        ClientHandler old = online.put(name, handler);
        if (old != null && old != handler) {
            old.close(); // same name connected again: the newest connection wins
        }
        return mailbox;
    }

    Mailbox mailboxFor(String name) {
        return mailboxes.get(name);
    }



    // called when a connection ends
    void unregister(String name, ClientHandler handler) {
        // only if this is still the live connection for the name (not replaced by a reconnect)
        if (online.remove(name, handler)) {
            mailboxes.get(name).returnUnacked();
        }
    }

    void connectionClosed(ClientHandler handler) {
        connections.remove(handler);
        openConnections.decrementAndGet();
    }

    // push waiting messages to the recipient if they are online right now
    void deliver(String name) {
        ClientHandler handler = online.get(name);
        if (handler != null) {
            handler.deliverPending();
        }
    }

    public void stop() {
        running = false;
        try {
            serverSocket.close();
        } catch (IOException ignored) {
            // already closed
        }
        connections.forEach(ClientHandler::close);
        threads.shutdownNow();
        try {
            threads.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println("relay stopped");
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        RelayServer server = new RelayServer(Config.defaults(port));
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop)); // ctrl+c stops cleanly
    }
}