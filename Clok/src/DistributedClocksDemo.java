package clok;


import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

public class DistributedClocksDemo {

    enum Mode { PHYSICAL, LAMPORT, VECTOR }

    // --------- Relógio físico "simulado" com offset + drift ---------
    static final class PhysicalClock {
        private final long offsetMs;     // adianta/atrasa em ms
        private final double drift;      // ex: 1.0008 corre mais rápido

        PhysicalClock(long offsetMs, double drift) {
            this.offsetMs = offsetMs;
            this.drift = drift;
        }

        long nowMs() {
            long base = System.currentTimeMillis();
            return (long) (base * drift) + offsetMs;
        }

        @Override
        public String toString() {
            return "offsetMs=" + offsetMs + ", drift=" + drift;
        }
    }

    // --------- Lamport ---------
    static final class LamportClock {
        private int t = 0;

        synchronized int onInternalEvent() {
            t++;
            return t;
        }

        synchronized int onSend() {
            t++;
            return t;
        }

        synchronized int onReceive(int received) {
            t = Math.max(t, received) + 1;
            return t;
        }

        synchronized int get() { return t; }
    }

    // --------- Vetorial ---------
    static final class VectorClock {
        private final int[] v;
        private final int id;

        VectorClock(int n, int id) {
            this.v = new int[n];
            this.id = id;
        }

        synchronized int[] onLocalEvent() {
            v[id]++;
            return v.clone();
        }

        synchronized int[] onSend() {
            v[id]++;
            return v.clone();
        }

        synchronized int[] onReceive(int[] msgV) {
            for (int i = 0; i < v.length; i++) v[i] = Math.max(v[i], msgV[i]);
            v[id]++;
            return v.clone();
        }

        synchronized int[] snapshot() { return v.clone(); }
    }

    // Relação entre vetores: A <= B (A aconteceu-antes de B), etc.
    static String compareVectors(int[] a, int[] b) {
        boolean aLeqB = true;
        boolean bLeqA = true;
        boolean equal = true;

        for (int i = 0; i < a.length; i++) {
            if (a[i] > b[i]) aLeqB = false;
            if (b[i] > a[i]) bLeqA = false;
            if (a[i] != b[i]) equal = false;
        }
        if (equal) return "EQUAL";
        if (aLeqB) return "A->B (A happened-before B)";
        if (bLeqA) return "B->A (B happened-before A)";
        return "CONCURRENT";
    }

    // --------- Mensagem ---------
    // formato: mode|from|kind|lamport|v0,v1,v2
    static final class Message {
        final Mode mode;
        final int from;
        final String kind;   // "SEND" etc
        final int lamport;   // -1 se não usado
        final int[] vector;  // null se não usado

        Message(Mode mode, int from, String kind, int lamport, int[] vector) {
            this.mode = mode;
            this.from = from;
            this.kind = kind;
            this.lamport = lamport;
            this.vector = vector;
        }

        String encode() {
            String vStr = (vector == null) ? "" : join(vector);
            return mode.name() + "|" + from + "|" + kind + "|" + lamport + "|" + vStr;
        }

        static Message decode(String s) {
            String[] parts = s.split("\\|", -1);
            Mode mode = Mode.valueOf(parts[0]);
            int from = Integer.parseInt(parts[1]);
            String kind = parts[2];
            int lamport = Integer.parseInt(parts[3]);

            int[] vector = null;
            if (parts.length >= 5 && !parts[4].isEmpty()) {
                String[] nums = parts[4].split(",");
                vector = new int[nums.length];
                for (int i = 0; i < nums.length; i++) vector[i] = Integer.parseInt(nums[i]);
            }
            return new Message(mode, from, kind, lamport, vector);
        }

        static String join(int[] v) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < v.length; i++) {
                if (i > 0) sb.append(",");
                sb.append(v[i]);
            }
            return sb.toString();
        }
    }

    // --------- Processo (thread) ---------
    static final class Node {
        final int id;
        final int n;
        final int[] ports;
        final Mode mode;

        final PhysicalClock physicalClock;
        final LamportClock lamportClock = new LamportClock();
        final VectorClock vectorClock;

        volatile boolean running = true;
        ServerSocket serverSocket;

        Thread listenerThread;
        Thread workerThread;

        Node(int id, int n, int[] ports, Mode mode) {
            this.id = id;
            this.n = n;
            this.ports = ports;
            this.mode = mode;

            // skew/drift por processo para evidenciar "físico" sem sincronização
            long offset = ThreadLocalRandom.current().nextLong(-2500, 2500); // +/- 2.5s
            double drift = 1.0 + ThreadLocalRandom.current().nextDouble(-0.002, 0.002); // +/- 0.2%
            this.physicalClock = new PhysicalClock(offset, drift);

            this.vectorClock = new VectorClock(n, id);
        }

        void start() throws IOException {
            serverSocket = new ServerSocket(ports[id]);
            serverSocket.setSoTimeout(400); // pra conseguir parar sem travar no accept()

            listenerThread = new Thread(this::listenLoop, "Node-" + id + "-listener");
            workerThread = new Thread(this::workLoop, "Node-" + id + "-worker");

            log("BOOT", "-", "physicalSkew={" + physicalClock + "}");

            listenerThread.start();
            workerThread.start();
        }

        void stop() {
            running = false;
            try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
        }

        void join() throws InterruptedException {
            if (workerThread != null) workerThread.join();
            if (listenerThread != null) listenerThread.join();
        }

        private void listenLoop() {
            while (running) {
                try (Socket socket = serverSocket.accept()) {
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    String raw = in.readUTF();
                    Message msg = Message.decode(raw);
                    onReceive(msg);
                } catch (SocketTimeoutException ignore) {
                    // loop continua
                } catch (IOException e) {
                    if (running) log("ERR", "-", "listener: " + e.getMessage());
                }
            }
            log("STOP", "-", "listener stopped");
        }

        private void workLoop() {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            int events = 12;

            for (int k = 0; k < events; k++) {
                sleepMs(rnd.nextInt(120, 520));

                boolean doSend = rnd.nextDouble() < 0.60;
                if (!doSend) {
                    onInternalEvent();
                } else {
                    int to = pickOther(rnd);
                    onSend(to);
                }
            }

            // dá um tempinho pra receber mensagens que estiverem "em voo"
            sleepMs(800);
            running = false;
            log("DONE", "-", "worker finished");
        }

        private int pickOther(ThreadLocalRandom rnd) {
            int to;
            do { to = rnd.nextInt(n); } while (to == id);
            return to;
        }

        private void onInternalEvent() {
            long phys = physicalClock.nowMs();

            int lam = -1;
            int[] vec = null;

            if (mode == Mode.LAMPORT) lam = lamportClock.onInternalEvent();
            if (mode == Mode.VECTOR) vec = vectorClock.onLocalEvent();

            log("LOCAL", "-", formatClocks(phys, lam, vec));
        }

        private void onSend(int to) {
            long phys = physicalClock.nowMs();
            int lam = -1;
            int[] vec = null;

            if (mode == Mode.LAMPORT) lam = lamportClock.onSend();
            if (mode == Mode.VECTOR) vec = vectorClock.onSend();

            Message msg = new Message(mode, id, "MSG", lam, vec);
            sendTcp(to, msg);

            log("SEND", String.valueOf(to), formatClocks(phys, lam, vec));
        }

        private void onReceive(Message msg) {
            long phys = physicalClock.nowMs();
            int lam = -1;
            int[] vec = null;

            if (mode == Mode.LAMPORT) {
                lam = lamportClock.onReceive(msg.lamport);
            } else if (mode == Mode.VECTOR) {
                int[] before = vectorClock.snapshot();
                String rel = compareVectors(msg.vector, before);
                vec = vectorClock.onReceive(msg.vector);
                log("RECV", String.valueOf(msg.from),
                        "relation(msgVsLocalBefore)=" + rel + " " + formatClocks(phys, -1, vec));
                return;
            }

            log("RECV", String.valueOf(msg.from), formatClocks(phys, lam, vec));
        }

        private void sendTcp(int to, Message msg) {
            try (Socket socket = new Socket("127.0.0.1", ports[to])) {
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                out.writeUTF(msg.encode());
                out.flush();
            } catch (IOException e) {
                log("ERR", String.valueOf(to), "sendTcp: " + e.getMessage());
            }
        }

        private String formatClocks(long phys, int lam, int[] vec) {
            StringBuilder sb = new StringBuilder();
            sb.append("phys=").append(phys);
            if (mode == Mode.LAMPORT) sb.append(" lamport=").append(lam);
            if (mode == Mode.VECTOR) sb.append(" vector=").append(vec == null ? "null" : Message.join(vec));
            return sb.toString();
        }

        private void log(String type, String peer, String extra) {
            // saída padrão de log: [PID] TYPE peer=... | ...
            System.out.printf("[P%d] %-5s peer=%-2s | %s%n", id, type, peer, extra);
        }

        private void sleepMs(long ms) {
            try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
        }
    }

    // --------- MAIN ---------
    public static void main(String[] args) throws Exception {
        Mode mode = parseMode(args);
        int n = 3;
        int basePort = 6000;

        int[] ports = new int[n];
        for (int i = 0; i < n; i++) ports[i] = basePort + i;

        System.out.println("=== DistributedClocksDemo mode=" + mode + " ports=" + Arrays.toString(ports) + " ===");

        Node[] nodes = new Node[n];
        for (int i = 0; i < n; i++) nodes[i] = new Node(i, n, ports, mode);

        for (Node node : nodes) node.start();

        for (Node node : nodes) node.join();

        for (Node node : nodes) node.stop();

        System.out.println("=== END mode=" + mode + " ===");
        System.out.println();
        System.out.println("Dica de leitura:");
        if (mode == Mode.PHYSICAL) {
            System.out.println("- Observe que 'phys' pode sugerir ordens estranhas (skew/drift).");
        } else if (mode == Mode.LAMPORT) {
            System.out.println("- Lamport garante consistência causal: ao receber, o contador avança com max()+1.");
        } else {
            System.out.println("- Vetorial permite detectar CONCURRENT comparando vetores (veja relation(msgVsLocalBefore)).");
        }
    }

    private static Mode parseMode(String[] args) {
        if (args.length == 0) {
            return Mode.PHYSICAL;
        }
        String m = args[0].trim().toLowerCase(Locale.ROOT);
        return switch (m) {
            case "physical", "fisico" -> Mode.PHYSICAL;
            case "lamport" -> Mode.LAMPORT;
            case "vector", "vetor", "vetorial" -> Mode.VECTOR;
            default -> throw new IllegalArgumentException("Modo inválido. Use: physical | lamport | vector");
        };
    }
}
