package ds.assignment.tom;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Scanner;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.FileHandler;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import poisson.PoissonProcess;

public class Peer {
    private final String host;
    private final Logger logger;
    private final ConcurrentHashMap<String, String> IPTable;
    private final ConcurrentHashMap<String, PrintWriter> connections;
    private final LamportClock clock;
    private final MessageQueue q;
    PoissonProcess pp;
    Random random;

    public Peer(String hostname) {
        host = hostname;
        logger = Logger.getLogger("logfile");
        IPTable = new ConcurrentHashMap<>();
        connections = new ConcurrentHashMap<>();
        clock = new LamportClock();
        q = new MessageQueue();
        random = new Random();
        pp = new PoissonProcess(1, random);
        try {
            FileHandler handler = new FileHandler("./" + hostname + "_peer.log", true);
            logger.addHandler(handler);
            SimpleFormatter formatter = new SimpleFormatter();
            handler.setFormatter(formatter);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) throws Exception {
        String myHost = InetAddress.getLocalHost().getHostName();
        Peer myPeer = new Peer(myHost);
        if (args.length == 0) {
            myPeer.logger.severe("No arguments, can't run the program.");
        } else {
            boolean malicious_peer = args.length==2 && "malicious".equals(args[1]);
            String links = args[0];
            String[] linkList = links.split(",");
            Listener l = new Listener(myPeer.logger, myHost, myPeer.clock, myPeer.q, myPeer);
            for (String peer : linkList) {
                myPeer.addPeer(peer);
            }
            for (String peer : linkList) {
                myPeer.connectPeer(peer);
            }
            // only start reading after connecting to everyone, so that the acks reach all the peers
            new Thread(l).start();
            ArrayList<String> words = myPeer.readFile("words.txt");
            myPeer.logger.info(() -> myHost + " table:" + myPeer.IPTable);
            while (true) {
                double time = myPeer.pp.timeForNextEvent() * 1000;
                Thread.sleep((long) (time));
                String word = words.get(myPeer.random.nextInt(words.size()));
                myPeer.writeMessage("word", word);
                if(malicious_peer){
                    myPeer.writeForgedMessage(1, word);
                    int clockValueAltered = myPeer.clock.getValue()+1000;
                    myPeer.writeForgedMessage(clockValueAltered, word);
                }
            }

        }
    }

    public void addPeer(String hostname) throws InterruptedException {
        boolean added = false;
        while (!added) {
            try {
                String ipPeer = InetAddress.getByName(hostname).getHostAddress();
                IPTable.put(hostname, ipPeer);
                added = true;
            } catch (UnknownHostException e) {
                logger.warning(e.getMessage());
                Thread.sleep(1000);
            }
        }
    }

    public void connectPeer(String name) throws InterruptedException {
        boolean connected = false;
        while (!connected) {
            try {
                Socket s = new Socket();
                s.connect(new InetSocketAddress(IPTable.get(name), Listener.PEER_PORT), 2000);
                PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                connections.put(name, out);
                connected = true;
            } catch (IOException e) {
                logger.warning(() -> "couldn't connect to " + name + ": " + e.getMessage());
                Thread.sleep(1000);
            }
        }
    }

    // takes the timestamp and sends in one step (synchronized), so messages leave in timestamp order
    // otherwise an ack wouldn't guarantee that no earlier message is still to come.
    public synchronized void writeMessage(String type, String rest) {
        int c = clock.tick();
        String msg = type + ":" + c + ":" + host + ":" + rest;
        if ("word".equals(type)) {
            Message m = new Message(c, rest, host);
            q.addMessage(m);
            logger.info(() -> "queue size:" + q.size());
        } else if ("ack".equals(type)) {
            int v = q.addAck(rest, host);
            logger.info(() -> rest + " has " + v + " acks");
        }
        for (PrintWriter out : connections.values()) {
            out.println(msg);
        }
        logger.info(() -> "sent:" + msg);

    }

    // only for testing: sends a false timestamp, without changing this peer's clock or queue
    public synchronized void writeForgedMessage(int timestamp, String word){
        String msg = "word:" + timestamp + ":" + host + ":" + word;     
        for (PrintWriter out : connections.values()) {
            out.println(msg);
        }
        logger.info(() -> "forged:" + msg);
    }

    public ArrayList<String> readFile(String filename) throws FileNotFoundException {
        ArrayList<String> lines = new ArrayList<>();
        try (Scanner reader = new Scanner(new File(filename))) {
            while (reader.hasNextLine()) {
                lines.add(reader.nextLine());
            }
        }
        return lines;
    }
}

// accepts connections and starts one ConnectionHandler thread for each peer
class Listener implements Runnable {
    static final int PEER_PORT = 20000;
    @SuppressWarnings("NonConstantLogger")
    Logger logger;
    ServerSocket server;
    LamportClock clock;
    MessageQueue q;
    Peer p;

    public Listener(Logger logger, String ipAddress, LamportClock clock, MessageQueue q, Peer p) throws IOException {
        this.logger = logger;
        this.server = new ServerSocket(PEER_PORT, 50, InetAddress.getByName(ipAddress));
        this.clock = clock;
        this.q = q;
        this.p = p;
    }

    @Override
    public void run() { // the thread's body
        while (true) {
            try {
                Socket s = server.accept();
                ConnectionHandler ch = new ConnectionHandler(s, logger, clock, q, p);
                new Thread(ch).start();
            } catch (Exception e) {
                logger.warning(() -> "error: " + e.getMessage());
            }
        }
    }

}

// reads the messages of one peer: rejects forged timestamps, acknowledges words and counts acks
class ConnectionHandler implements Runnable {
    Socket s;
    Logger logger;
    LamportClock clock;
    MessageQueue q;
    Peer p;
    private static final int MARGIN = 100; // largest honest gap measured: 21

    public ConnectionHandler(Socket s, Logger logger, LamportClock clock, MessageQueue q, Peer p) {
        this.s = s;
        this.logger = logger;
        this.clock = clock;
        this.q = q;
        this.p = p;
    }

    @Override
    @SuppressWarnings("LoggerStringConcat")
    public void run() {
        try (
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));) {
            String input;
            int last = 0; // last accepted timestamp of this peer
            while ((input = in.readLine()) != null) {
                String[] inputList = input.split(":", 4);
                int c = Integer.parseInt(inputList[1]);
                int clockValue = clock.getValue();
                int gap = c-clockValue;
                // check before updating the clock, or a forged future timestamp would push the clock forward
                if(c<=last){
                    logger.warning("REJECTED: the timestamp " + c + " is lower or equal than the last timestamp received from this sender " + last + " (message: " + input + ")");
                    continue;
                } else if (c>(clockValue+MARGIN)) {
                    logger.warning("REJECTED: the timestamp " + c + " surpasses the margin " + MARGIN + " defined (timestamp - clockValue=" + gap  + "). Input: " + input);
                    continue;
                } 
                last = c; // only accepted messages count
                int cUpdate = clock.update(c);
                logger.info("clock is now " + cUpdate);
                if ("word".equals(inputList[0])) {
                    Message m = new Message(c, inputList[3], inputList[2]);
                    q.addMessage(m);
                    p.writeMessage("ack", m.getKey());
                    logger.info("queue size:" + q.size());
                    logger.info("Message added to queue:" + m.toString());
                } else if ("ack".equals(inputList[0])) {
                    int v = q.addAck(inputList[3], inputList[2]);
                    logger.info(inputList[3] + " has " + v + " acks");
                }
            }
        } catch (Exception e) {
            logger.warning(() -> "Error handling a connection: " + e);
        }
    }

}

// lamport clock: +1 when sending, max(mine, received) + 1 when receiving
class LamportClock {
    private int counter;

    public LamportClock() {
        counter = 0;
    }

    public synchronized int tick() {
        counter++;
        return counter;
    }

    public synchronized int update(int t) {
        counter = Math.max(counter, t) + 1;
        return counter;
    }

    public synchronized int getValue(){
        return counter;
    }
}

// a word with its timestamp and sender, its key (timestamp:sender) is unique
class Message implements Comparable<Message> {
    private final int timestamp;
    private final String text;
    private final String sender;

    public Message(int timestamp, String text, String sender) {
        this.timestamp = timestamp;
        this.sender = sender;
        this.text = text;
    }

    @Override
    // global order: smaller timestamp first; if equal, the sender's name decides, the same way in every peer
    public int compareTo(Message other) {
        if (timestamp != other.timestamp) {
            return Integer.compare(timestamp, other.timestamp);
        }
        return sender.compareTo(other.sender);
    }

    @Override
    public String toString() {
        String msg = timestamp + ":" + sender + ":" + text;
        return msg;
    }

    public synchronized String getKey() {
        String msg = timestamp + ":" + sender;
        return msg;
    }
}

// words waiting to be printed, in the global order, and the acks each one has received
class MessageQueue {
    PriorityQueue<Message> q;
    Map<String, Set<String>> map;
    private static final int ACKS_NEEDED = 5; // everyone except the author: the word itself already carries the author's timestamp

    public MessageQueue() {
        q = new PriorityQueue<>();
        map = new HashMap<>();
    }

    public synchronized void addMessage(Message m) {
        q.add(m);
    }

    public synchronized int size() {
        return q.size();
    }

    // an ack can arrive before its word, so the entry is created here if it doesn't exist yet
    public synchronized int addAck(String key, String peer) {
        if (!map.containsKey(key)) {
            Set<String> s = new HashSet<>();
            map.put(key, s);
        }
        map.get(key).add(peer);
        int count = map.get(key).size();
        deliver();
        return count;
    }

    // prints a word only when it is first in the queue and has all its acks
    // it's a loop because printing one word can unblock the next ones.
    private synchronized void deliver() {
        while (!q.isEmpty()) {
            Message head = q.peek();
            Set<String> acks = map.get(head.getKey());
            if (acks == null || acks.size() < ACKS_NEEDED) {
                return;
            }
            q.poll();
            map.remove(head.getKey());
            System.out.println("DELIVERED " + head);
        }
    }

}