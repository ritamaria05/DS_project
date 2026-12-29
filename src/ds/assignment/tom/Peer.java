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
import java.util.ArrayList;
import java.util.Random;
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

    public Peer(String hostname) {
        host = hostname;
        logger = Logger.getLogger("logfile");
        IPTable = new ConcurrentHashMap<>();
        connections = new ConcurrentHashMap<>();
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
            Listener l = new Listener(myPeer.logger, myHost);
            new Thread(l).start();
            for (String peer : linkList) {
                myPeer.addPeer(peer);
            }
            for(String peer : linkList) {
                myPeer.connectPeer(peer);
            }
            for(PrintWriter out : myPeer.connections.values()){
                out.println("hello from " + myHost);
            }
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
}

class Listener implements Runnable {
    static final int PEER_PORT = 20000;
    @SuppressWarnings("NonConstantLogger")
    Logger logger;
    ServerSocket server;

    public Listener(Logger logger, String ipAddress) throws IOException {
        this.logger = logger;
        this.server = new ServerSocket(PEER_PORT, 50, InetAddress.getByName(ipAddress));

    }

    @Override
    public void run() { // the thread's body
        while (true) {
            try {
                Socket s = server.accept();
                ConnectionHandler ch = new ConnectionHandler(s, logger);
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

    public ConnectionHandler(Socket s, Logger logger) {
        this.s = s;
        this.logger = logger;
    }
    @Override
    public void run() {
        try (
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));) {
            String input;
            while ((input = in.readLine()) != null) {
                logger.info(input);
            }
        } catch (Exception e) {
            logger.warning(() -> "Error handling a connection: " + e);
        }
    }

}