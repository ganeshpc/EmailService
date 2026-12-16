package com.company.emailservice.smtp;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A small SMTP server that accepts mail or fails with a chosen reply code.
 *
 * <p>GreenMail cannot be told, per message, to answer 451 or 550 and then accept
 * the next one. This server can. It speaks just enough SMTP for Simple Java Mail:
 * a greeting, EHLO, MAIL, RCPT, DATA, and QUIT. It does not speak TLS.
 */
public final class ScriptedSmtpServer implements AutoCloseable {

    private final ServerSocket server;
    private final ExecutorService threads = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "scripted-smtp");
        thread.setDaemon(true);
        return thread;
    });
    private final List<String> messages = new CopyOnWriteArrayList<>();
    private final ConcurrentLinkedQueue<String> dataReplies = new ConcurrentLinkedQueue<>();
    private final AtomicInteger dropsRemaining = new AtomicInteger();
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private volatile String stickyDataReply;
    private volatile String stickyRcptReply;
    private volatile boolean dropAll;
    private volatile boolean closed;

    private ScriptedSmtpServer(ServerSocket server) {
        this.server = server;
    }

    /**
     * Binds an ephemeral port on localhost and accepts connections.
     *
     * @return the running server
     */
    public static ScriptedSmtpServer start() {
        try {
            ServerSocket socket = new ServerSocket(0, 50, java.net.InetAddress.getByName("127.0.0.1"));
            ScriptedSmtpServer server = new ScriptedSmtpServer(socket);
            Thread accept = new Thread(server::acceptLoop, "scripted-smtp-accept");
            accept.setDaemon(true);
            accept.start();
            return server;
        } catch (IOException ex) {
            throw new IllegalStateException("could not bind the scripted SMTP server", ex);
        }
    }

    /** @return the port Simple Java Mail should connect to */
    public int port() {
        return server.getLocalPort();
    }

    /**
     * Clears scripts and stored messages. Call this between tests.
     */
    public void reset() {
        dataReplies.clear();
        dropsRemaining.set(0);
        stickyDataReply = null;
        stickyRcptReply = null;
        dropAll = false;
        messages.clear();
    }

    /**
     * The next DATA command ends with this reply instead of 250. Later messages are accepted.
     *
     * @param code SMTP reply code, such as 451 or 550
     * @param text text after the code
     */
    public void failDataNext(int code, String text) {
        dataReplies.add(code + " " + text);
    }

    /**
     * Every DATA command ends with this reply until {@link #reset()}.
     *
     * @param code SMTP reply code
     * @param text text after the code
     */
    public void failDataAlways(int code, String text) {
        stickyDataReply = code + " " + text;
    }

    /**
     * Every RCPT TO is rejected until {@link #reset()}.
     *
     * @param code SMTP reply code, usually 550
     * @param text text after the code, such as {@code 5.1.1 recipient rejected}
     */
    public void rejectRecipientAlways(int code, String text) {
        stickyRcptReply = code + " " + text;
    }

    /**
     * The next {@code count} connections are closed before the greeting, which the
     * client sees as a dropped connection.
     *
     * @param count how many connections to drop
     */
    public void dropNext(int count) {
        dropsRemaining.addAndGet(count);
    }

    /**
     * Closes sockets the pool is already holding and refuses new ones until
     * {@link #reset()} or another call with {@code false}. The pool replaces a dead
     * connection, so dropping only the next accept would let the send succeed.
     *
     * @param drop true to fail connects and kill current sessions
     */
    public void dropAll(boolean drop) {
        dropAll = drop;
        if (!drop) {
            return;
        }
        for (Socket socket : open) {
            try {
                socket.close();
            } catch (IOException ex) {
                // The handler closes it too.
            }
        }
    }

    /** @return raw messages accepted with a 250 reply, in arrival order */
    public List<String> messages() {
        return List.copyOf(messages);
    }

    /**
     * Stops accepting. In-flight connections end on their own.
     */
    @Override
    public void close() {
        closed = true;
        threads.shutdownNow();
        try {
            server.close();
        } catch (IOException ex) {
            // The test is finished either way.
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket socket = server.accept();
                if (dropAll) {
                    socket.close();
                    continue;
                }
                threads.execute(() -> handle(socket));
            } catch (IOException ex) {
                if (!closed) {
                    throw new IllegalStateException("scripted SMTP accept failed", ex);
                }
            }
        }
    }

    private void handle(Socket socket) {
        open.add(socket);
        try (socket) {
            socket.setSoTimeout(20_000);
            if (dropAll || dropsRemaining.get() > 0) {
                if (dropsRemaining.get() > 0) {
                    dropsRemaining.decrementAndGet();
                }
                return;
            }
            BufferedReader in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            BufferedWriter out = new BufferedWriter(
                    new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.ISO_8859_1));
            write(out, "220 localhost scripted");
            boolean data = false;
            StringBuilder body = new StringBuilder();
            String line;
            while ((line = in.readLine()) != null) {
                if (data) {
                    if (".".equals(line)) {
                        data = false;
                        finishData(out, body.toString());
                        body.setLength(0);
                    } else {
                        body.append(line.startsWith("..") ? line.substring(1) : line).append('\n');
                    }
                    continue;
                }
                String command = line.toUpperCase(java.util.Locale.ROOT);
                if (command.startsWith("EHLO") || command.startsWith("HELO")) {
                    write(out, "250 localhost");
                } else if (command.startsWith("MAIL")) {
                    write(out, "250 2.1.0 ok");
                } else if (command.startsWith("RCPT")) {
                    write(out, stickyRcptReply == null ? "250 2.1.5 ok" : stickyRcptReply);
                } else if ("DATA".equals(command)) {
                    write(out, "354 send the message");
                    data = true;
                } else if (command.startsWith("QUIT")) {
                    write(out, "221 bye");
                    return;
                } else if (command.startsWith("RSET") || command.startsWith("NOOP")) {
                    write(out, "250 ok");
                } else if (command.startsWith("STARTTLS")) {
                    write(out, "502 TLS is not available");
                } else {
                    write(out, "250 ok");
                }
            }
        } catch (IOException ex) {
            // The client went away, or a test closed the socket to force a connection error.
        } finally {
            open.remove(socket);
        }
    }

    private void finishData(BufferedWriter out, String body) throws IOException {
        String sticky = stickyDataReply;
        String reply = sticky != null ? sticky : dataReplies.poll();
        if (reply == null) {
            messages.add(body);
            write(out, "250 2.0.0 ok");
        } else {
            write(out, reply);
        }
    }

    private static void write(BufferedWriter out, String line) throws IOException {
        out.write(line);
        out.write("\r\n");
        out.flush();
    }
}
