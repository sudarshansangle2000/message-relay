Approach

What I built

It's one Java process that listens on a TCP port. Every client that connects gets two virtual threads, one to read what it sends and one to write back to it. Each registered name has its own mailbox in memory, and the mailbox stays around when the client goes offline.

I went with at-least-once delivery. A message only leaves the mailbox when the recipient acks it. If a client gets a message and disconnects before acking, it gets that message again the next time it registers.

What "done" meant for me

These are the points the solution had to meet. Each one has a test behind it:

Several clients can register at the same time, each with its own name. (sendDeliverAndAck, slowClientDoesNotBlockOthers)
A client can send a message with an id to another client. (sendDeliverAndAck)
The sender always hears back: OK ACCEPTED, OK DUPLICATE or an ERR. (sendDeliverAndAck, limitsAreEnforced, invalidInputGetsAClearError)
The recipient gets the message and acks it. (sendDeliverAndAck)
Messages for an offline client are kept, up to a limit. (offlineMessagesArriveOnReconnect, limitsAreEnforced)
When that client registers again it gets them, in order. (offlineMessagesArriveOnReconnect, deliversInFifoOrder)
A message that was delivered but not acked comes again after reconnecting. One that was acked doesn't. (unackedMessageIsRedeliveredButAckedOneIsNot, unackedMessagesGoBackToTheFrontInOrder)
Sending the same id twice, or acking twice, doesn't break anything. (duplicateSendsAndStaleAcksAreHandled, ackRemovesOnlyOnceAndIgnoresUnknownIds)
Mailboxes, message size, line size, connections and buffers all have limits. (limitsAreEnforced, overlongLineClosesOnlyThatConnection. The connection and name limits are in the code but I didn't write tests for them, see Testing.)
One slow or badly behaved client can't hold up the others. (slowClientDoesNotBlockOthers, overlongLineClosesOnlyThatConnection)
Lots of sends at once don't lose or mix up messages. (concurrentAddsAreNotLost)
The server shuts down cleanly. (stopClosesClientConnections)
Why Java 21 and no frameworks

Java is what I've used most in my work, so it was the obvious choice. The exercise is about networking, so I stuck to plain JDK sockets rather than pulling in something like Netty or Spring. That way all the interesting parts are visible in my own code.

Java 21 gave me two useful things. Records made Message and Config one line each. Virtual threads meant I could keep the simple "one thread per connection" design without worrying about hundreds of clients using up real OS threads. I developed on JDK 25 but the build targets 21.

JUnit 5 is the only dependency, and only for tests.

The protocol

Plain text, one command per line, words separated by spaces. Everything after the recipient in a SEND is the message body. I chose text because I could test it by hand with nc and read exactly what was going on, which helped a lot while debugging.

What the client can send:

Command	What it does
REGISTER <name>	Claim a name (letters, digits, -, _, up to 32 characters)
SEND <msgId> <to> <body>	Send a message (id: letters, digits, -, _, up to 64 characters)
ACK <msgId>	Say a message was received
PING	Keep the connection alive, server answers PONG
QUIT	Close the connection

What the server sends back:

Line	Meaning
OK REGISTERED <name>	You're registered
OK ACCEPTED <msgId>	Stored for the recipient
OK DUPLICATE <msgId>	Already have that id for that recipient, nothing changed
OK ACKED <msgId>	Removed from your mailbox
DELIVER <msgId> <from> <body>	A message for you
PONG	Reply to PING
ERR <CODE> <detail>	Something was wrong. The connection stays open unless noted below

Error codes: BAD_COMMAND, BAD_NAME, NOT_REGISTERED, ALREADY_REGISTERED, UNKNOWN_RECIPIENT, TOO_LARGE, MAILBOX_FULL, UNKNOWN_MESSAGE. Three of them also close the connection: SERVER_FULL (too many connections), LINE_TOO_LONG and TIMEOUT.

How a connection goes

A client connects. If there are already maxClients connections, it gets ERR SERVER_FULL and is closed.

It has to REGISTER first. Until then SEND and ACK just get ERR NOT_REGISTERED. You can only register once per connection.

After that it can send and ack whenever it likes, and the server pushes DELIVER lines as messages come in. PING is there so a quiet client doesn't hit the idle timeout.

A connection ends when the client quits or drops, sends a line that's too long, goes quiet past the timeout, stops reading so its outbox fills up, someone else registers the same name, or the server stops. Whatever the reason, the server frees the slot, and if that connection was the live one for its name, any unacked messages go back to the front of the mailbox.

To reconnect, a client just opens a new connection and registers the same name again. There's no session token, the name is the identity. Unacked messages come first, then the rest, all in the original order. If the old connection is somehow still open, the new one wins and the old one is closed. I did it this way because a client whose network died might reconnect before the server has noticed the old socket is dead.

Acks can come in any order, any time after the message arrives. A client can only ack messages in its own mailbox. Until it's acked, a message still counts towards the mailbox limit.

How the state is kept safe across threads

RelayServer has two ConcurrentHashMaps: mailboxes (name to mailbox, kept even when offline) and online (name to the live connection).

A Mailbox has a pending queue (not sent yet) and an unacked map (sent, waiting for an ack). I made every method synchronized. It's the simplest way to make sure two people sending to the same name at the same moment can't corrupt it, and the lock is per mailbox, so different names don't block each other.

Each connection has its own small outbox queue (ArrayBlockingQueue), and only that connection's writer thread ever writes to its socket. So another client's thread never has to wait on a slow socket.

Two bugs I hit along the way:

The server exited straight after starting. My first version ran the accept loop on a virtual thread. Virtual threads are daemon threads, so once main returned there was nothing keeping the JVM alive. Moving the accept loop to a normal platform thread fixed it.
A message could occasionally be delivered twice. Registration used to send OK REGISTERED first and put the unacked messages back afterwards. If a new message arrived in that small gap, it could go out twice. It only failed now and then when I ran the tests over and over. A stress test with 500 registrations racing with sends showed it 8 times. Now registration holds the connection's lock for all of it (attach mailbox, put unacked back, reply, deliver), and the same stress test gives 0.
Delivery rules
At-least-once. Only an ACK from the recipient removes a message. On disconnect, unacked messages go back to the front of the queue and get delivered again on reconnect.
Order (bonus 1). Messages for one recipient arrive in the order the server accepted them, and that still holds after a reconnect, because redelivered messages go back in front in their original order. There's no ordering between different recipients.
Duplicates. If a SEND uses an id that's already stored for that recipient, the answer is OK DUPLICATE and nothing is stored twice, so it's safe for a sender to retry. Once a message is acked its id is forgotten, so the same id later counts as a new message. Clients should use unique ids, like UUIDs.
Stale or repeated acks get ERR UNKNOWN_MESSAGE and change nothing.
The recipient must have registered at least once. Otherwise it's ERR UNKNOWN_RECIPIENT. This stops anyone creating unlimited mailboxes by sending to made-up names.
Limits and misbehaving clients

All the limits are in Config (listed in the README): connections, names, messages per mailbox, body size, line size, outbox size and idle time.

If a client stops reading, its outbox fills up and the server disconnects it instead of waiting. Its messages are still safe in the mailbox.
Unknown commands or bad arguments get an ERR, and the connection keeps working.
A line over the length limit closes the connection, so nobody can make the server hold unlimited data in memory.
A connection that's quiet past the idle timeout is closed.
Shutdown

stop() stops accepting new connections, closes every open one, and waits up to 5 seconds for the client threads to finish. A shutdown hook calls it when you press Ctrl+C.

Testing

./mvnw test runs 14 tests and takes about a second.

MailboxTest checks the mailbox on its own: order, the size limit, duplicates, unacked messages going back in the right order, acking twice or with an unknown id, and 8 threads adding at once without losing anything.

RelayServerTest starts a real server on a free port and talks to it over real sockets. It covers sending, delivering and acking, offline messages, redelivery of unacked (but not acked) messages, duplicates and stale acks, size and mailbox limits, bad input, a too-long line closing only that one connection, a slow client not blocking the others, and shutdown closing everyone.

Every test has a timeout, so if something hangs the test fails instead of the build sitting there forever.

What I didn't test: heavy load, the maxClients and maxNames limits, the idle timeout (it would make the tests slow) and running for a long time.

Building

./mvnw package compiles, runs the tests and makes a runnable jar. The GitHub Actions workflow runs ./mvnw -B verify on every push. Next I'd publish the jar, or a small Docker image, on tagged releases.

Limitations
Everything is in memory, so restarting the server loses all messages. I left this out to focus on getting delivery and concurrency right.
It's a single server. To scale out you'd need shared storage, or to split names across servers.
No authentication. Anyone can take any free name, or take over one that's in use.
One line per message, so bodies can't contain newlines, and spaces at the start and end get trimmed.
Duplicate detection only works while the message is still stored.
Logging is just two System.out lines. In a real service I'd use SLF4J with log levels and connection ids.
Optional bonuses
FIFO ordering: done.
Docker image: not done.
Persistence across restarts: not done.
What I'd do next
Save messages to an append-only log or a small database so they survive a restart.
Read the limits from a config file or environment variables.
Proper logging and a few metrics, like connected clients, mailbox sizes and rejected messages.
Tests for the connection and name limits and the idle timeout, using a short timeout in the test config.
Authentication for names, and a length-prefixed or JSON protocol if bodies ever need newlines.
Use of AI

I used Claude, an AI assistant, for a lot of this. It suggested the design, wrote the first version of the code and tests, and helped me write these docs.

I asked for something simple that I could fully explain, using only plain Java sockets. Then I went through it one class at a time, starting with Message and Mailbox, then the server and the connection handler, and kept asking why things were done a certain way, for example why each client needs its own writer thread and why the outbox has a fixed size.

I set up the project myself and tested everything by hand with nc: registering, sending, acking, offline delivery, disconnecting without acking and getting the message again, duplicates and errors. While doing that I found the server was exiting as soon as it started, which led to the accept-thread fix. I also raised the idle timeout from 60 seconds to 5 minutes because it kept kicking me out while I was testing. Running the test suite lots of times in a row, instead of just once, is what exposed the double-delivery race. I then used the AI to help write the stress test and the fix.

I spent more than 2 hours on it, including learning the parts that were new to me.