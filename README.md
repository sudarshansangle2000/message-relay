Message Relay

A small TCP message relay in Java. Clients register with a name, send messages to other names, and acknowledge what they receive. Messages for offline clients are kept in memory (within limits) and delivered when the client reconnects. Anything delivered but not acknowledged is delivered again after a reconnect (at-least-once delivery).

Prerequisites
Java 21 or newer (developed on JDK 25, compiled with --release 21)
Nothing else: the Maven wrapper (./mvnw) downloads Maven on first use
Build, test and run
bash
./mvnw test        # runs all unit and end-to-end tests (about 1 second)
./mvnw package     # runs the tests and builds target/message-relay-1.0-SNAPSHOT.jar
java -jar target/message-relay-1.0-SNAPSHOT.jar          # starts on port 9090
java -jar target/message-relay-1.0-SNAPSHOT.jar 7000     # starts on another port

On Windows use mvnw.cmd instead of ./mvnw.

The artifact is a single runnable jar with no external dependencies. Stop the server with Ctrl+C: a shutdown hook closes every client connection and stops all threads.

CI: .github/workflows/ci.yml runs ./mvnw -B verify on every push and pull request.

Dependencies
Runtime: none beyond the JDK.
Tests: JUnit 5 (junit-jupiter), declared in pom.xml with test scope and downloaded by Maven.
Build plugins (compiler, surefire, jar) are pinned to fixed versions in pom.xml.
Server lifecycle
Start: java -jar target/message-relay-1.0-SNAPSHOT.jar [port] prints relay listening on port <port>.
Stop: Ctrl+C (or kill <pid>). A shutdown hook stops accepting, closes every client connection, waits up to 5 seconds for client threads, and prints relay stopped.
In tests: new RelayServer(config).start() and stop(), with port 0 so the OS picks a free port.
State is in memory only, so stopping the server discards all messages.
Try it by hand

Open two terminals and connect with netcat:

# terminal 1
nc localhost 9090
REGISTER bob

# terminal 2
nc localhost 9090
REGISTER alice
SEND m1 bob hello bob

# terminal 1 now shows
DELIVER m1 alice hello bob
ACK m1

Disconnect bob before acking, reconnect, and register as bob again: m1 is delivered again.

Configuration

The port is the only command-line argument. All other limits live in one place, Config.defaults() in src/main/java/com/sudarshan/relay/Config.java:

Setting	Default	Meaning
port	9090	TCP port (0 picks a free port, used by the tests)
maxClients	100	Open connections at the same time
maxNames	1000	Registered names, one mailbox each
maxMailboxSize	100	Messages stored per name (pending + unacked)
maxBodyLength	1000	Characters in one message body
maxLineLength	2048	Characters in one protocol line
outboxSize	100	Lines queued for one client before it counts as too slow
idleTimeoutMs	300000	A connection that sends nothing for 5 minutes is closed (send PING to keep it alive)
Protocol (summary)

One UTF-8 text command per line, fields separated by single spaces. Full details and the reasoning are in APPROACH.md.

Client sends	Server replies
REGISTER <name>	OK REGISTERED <name>, then any waiting DELIVER lines
SEND <msgId> <to> <body>	OK ACCEPTED <msgId>, OK DUPLICATE <msgId> or ERR <CODE> ...
ACK <msgId>	OK ACKED <msgId> or ERR UNKNOWN_MESSAGE ...
PING	PONG
QUIT	connection closed

The server pushes DELIVER <msgId> <from> <body> to the recipient.

Project layout
src/main/java/com/sudarshan/relay/
RelayServer.java    accepts connections, owns mailboxes, shutdown
ClientHandler.java  one connection: reads commands, writes replies
Mailbox.java        messages for one name: pending and unacked
Message.java        record: id, from, to, body
Config.java         all limits
src/test/java/com/sudarshan/relay/
MailboxTest.java       unit tests, including concurrent adds
RelayServerTest.java   end-to-end tests over real sockets