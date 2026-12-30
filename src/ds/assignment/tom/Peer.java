package ds.assignment.tom;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.FileHandler;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

public class Peer {
    private final String host;
    private final Logger logger;
    private final ConcurrentHashMap<String, String> IPTable;
    private final ConcurrentHashMap<String, PrintWriter> connections;
    private final LamportClock clock;
    private final MessageQueue q;

    public Peer(String hostname) {
        host = hostname;
        logger = Logger.getLogger("logfile");
        IPTable = new ConcurrentHashMap<>();
        connections = new ConcurrentHashMap<>();
        clock = new LamportClock();
        q = new MessageQueue();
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
            return;
        } else {
            String links = args[0];
            String[] linkList = links.split(",");
            Listener l = new Listener(myPeer.logger, myHost, myPeer.clock, myPeer.q);
            for (String peer : linkList) {
                myPeer.addPeer(peer);
            }
            for(String peer : linkList) {
                myPeer.connectPeer(peer);
            }
            new Thread(l).start();
            myPeer.writeMessage("word", "hello");
            myPeer.logger.info(() -> myHost + " table:" + myPeer.IPTable);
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
        while(!connected){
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

    public synchronized void writeMessage(String type, String rest){
        int c = clock.tick();
        String msg = type + ":" + c + ":" + host + ":" + rest;
        if("word".equals(type)){
            Message m = new Message(c, rest, host);
            q.addMessage(m);
            logger.info("queue size:" + q.size());
        }
        for(PrintWriter out : connections.values()){
            out.println(msg);
        }
        logger.info("sent:" + msg);

    }
}

class Listener implements Runnable {
    static final int PEER_PORT = 20000;
    @SuppressWarnings("NonConstantLogger")
    Logger logger;
    ServerSocket server;
    LamportClock clock;
    MessageQueue q;

    public Listener(Logger logger, String ipAddress, LamportClock clock, MessageQueue q) throws IOException {
        this.logger = logger;
        this.server = new ServerSocket(PEER_PORT, 50, InetAddress.getByName(ipAddress));
        this.clock = clock;
        this.q = q;
    }

    @Override
    public void run() { // the thread's body
        while (true) {
            try {
                Socket s = server.accept();
                ConnectionHandler ch = new ConnectionHandler(s, logger, clock, q);
                new Thread(ch).start();
            } catch (Exception e) {
                logger.warning(() -> "error: " + e.getMessage());
            }
        }
    }

}

class ConnectionHandler implements Runnable {
    Socket s;
    Logger logger;
    LamportClock clock;
    MessageQueue q;

    public ConnectionHandler(Socket s, Logger logger, LamportClock clock, MessageQueue q) {
        this.s = s;
        this.logger = logger;
        this.clock = clock;
        this.q = q;
    }
    @Override
    public void run() {
        try (
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));) {
            String input;
            while ((input = in.readLine()) != null) {
                String[] inputList = input.split(":",4);
                int c = Integer.parseInt(inputList[1]);
                int cUpdate = clock.update(c);
                logger.info("clock is now " + cUpdate);
                if("word".equals(inputList[0])){
                    Message m = new Message(c, inputList[3], inputList[2]);
                    q.addMessage(m);
                    logger.info("queue size:" + q.size());
                    logger.info("Message added to queue:" + m.toString());
                    
                }
                
            }
        } catch (Exception e) {
            logger.warning(() -> "Error handling a connection: " + e);
        }
    }

}

class LamportClock {
    private int counter;

    public LamportClock(){
        counter = 0;
    }

    public synchronized int tick(){
        counter++;
        return counter;
    }

    public synchronized int update(int t){
        counter = Math.max(counter, t)+1;
        return counter;
    }
}

class Message implements Comparable<Message> {
    private final int timestamp;
    private final String text;
    private final String sender;

    public Message(int timestamp, String text, String sender){
        this.timestamp = timestamp;
        this.sender = sender;
        this.text = text;
    }

    @Override
    public int compareTo(Message other){
        if(timestamp != other.timestamp){
            return Integer.compare(timestamp, other.timestamp);
        }
        return sender.compareTo(other.sender);
    }

    @Override
    public String toString(){
        String msg = timestamp + ":" + sender + ":" + text;
        return msg;
    }
    public synchronized String getKey(){
        String msg = timestamp + ":" + sender;
        return msg;
    }
}

class MessageQueue {
    PriorityQueue<Message> q;
    Map<String,Set<String>> map;

    public MessageQueue() {
        q = new PriorityQueue<>();
        map = new HashMap<>();
    }

    public synchronized void addMessage(Message m){
        q.add(m);
    }

    public synchronized int size(){
        return q.size();
    }

    public synchronized int addAck(String key, String peer){
        if(!map.containsKey(key)){
            Set<String> s = new HashSet<>();
            map.put(key, s);
        }
        map.get(key).add(peer);
        return map.get(key).size();
    }

    
}