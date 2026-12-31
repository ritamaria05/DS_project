package ds.assignment.p2p;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.FileHandler;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import poisson.PoissonProcess;

class PeerValue { // the peer value can be random from 0 to 1 or [0|1]
    private double v;

    public PeerValue(double v) {
        this.v = v;
        System.out.println("VALUE " + v);
    }

    public synchronized double getValue() {
        return v;
    }

    public synchronized double updateValue(double newValue) {
        double oldValue = v;
        v = (v + newValue) / 2;
        System.out.println("VALUE " + v);
        return oldValue;
    }

    // adds the change instead of setting the average: v may have changed while sync waited for the reply, and setting it would lose that change
    public synchronized double addChange(double change) {
        v += change;
        System.out.println("VALUE " + v);
        return v;
    }
}

public class Peer {
	static final String LISTEN_ALL = "0.0.0.0";
    String host;
    Logger logger;
	
    public Peer(String hostname) {
	host   = hostname;
	logger = Logger.getLogger("logfile");
	try {
	    FileHandler handler = new FileHandler("./" + hostname + "_peer.log", true);
	    logger.addHandler(handler);
	    SimpleFormatter formatter = new SimpleFormatter();	
	    handler.setFormatter(formatter);	
	} catch ( Exception e ) {
	     e.printStackTrace();
	}
    }
    
    public static void main(String[] args) throws Exception {
        ArrayList<String> peers = new ArrayList<>();
        if(args.length > 1){
            String connections = args[1];
            if(connections != null){
                String[] c = connections.split(",");
                for(String p : c){
                    if(!peers.contains(p)){peers.add(p);}
                }
            }
        }
        double initialValue;
        if(args.length == 0 || args[0].equals("random")){
                initialValue = new Random().nextDouble();
        } else {
            initialValue = Double.parseDouble(args[0]);
        }
        PeerValue v = new PeerValue(initialValue);
		ConcurrentHashMap<String,String> map = new ConcurrentHashMap<>();
		String myHost = InetAddress.getLocalHost().getHostName();
        Peer peer = new Peer(myHost);
        peer.logger.info(() -> "new peer @ host=" + myHost + ", connections=" + peers + ", neighbor map=" + map + ", peer value=" + v.getValue());
        Listener l = new Listener(peer.logger, LISTEN_ALL, map, v);
        Synchronizer s = new Synchronizer(peer, v, map, peer.logger);
        new Thread(l).start();
        for (String p : peers) {
            peer.register(p, map);
        }
        new Thread(s).start();
		
    }

    public void register(String neighbour, ConcurrentHashMap<String,String> map) throws InterruptedException{
        // registers with a neighbour: it adds me to its map, and I add it to mine. retries until it works
        boolean registered = false;
        while(!registered){
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress(neighbour, Listener.PEER_PORT), Listener.CONNECT_TIMEOUT_MS);
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
                PrintWriter out = new PrintWriter(s.getOutputStream(), true);
                out.println("register:" + host);
                s.setSoTimeout(1000);
                String answer = in.readLine();
                if("ok".equals(answer)){
                    map.put(neighbour, neighbour); // name -> address: the same here, because Docker resolves the hostname
                    logger.info(() -> "Current map: " + map);
                    logger.info(() -> "Peer " + neighbour + " registered");
                    registered=true;
                } else {
                    logger.warning(() ->"Peer " + neighbour + " could not be registered");
                }
                
            } catch (Exception e) {
                logger.warning(() ->"Error registering a peer:" + e.getMessage());
            }
            if(!registered) {Thread.sleep(1000);}
        }
    }

    void sync(PeerValue v, ConcurrentHashMap<String,String> map) throws InterruptedException{
        // sends my value to a random neighbour and gets its old value back, so both end with the average
        ArrayList<String> peers = new ArrayList<>(map.keySet());
        if (peers.isEmpty()) {
            logger.info("No neighbours yet, skipping this sync");
            return;
        }
        String neighbour = peers.get(new Random().nextInt(peers.size()));

        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(neighbour, Listener.PEER_PORT), Listener.CONNECT_TIMEOUT_MS);
            s.setSoTimeout(1000);
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            PrintWriter out = new PrintWriter(s.getOutputStream(), true);

            double myValue = v.getValue();
            out.println("sync:" + myValue);
            double neighbourValue = Double.parseDouble(in.readLine());

            double avg = (myValue + neighbourValue)/2;
            double change = avg - myValue;
            double updatedValue = v.addChange(change);
            logger.info(() -> "Synced with " + neighbour + ": mine=" + myValue + ", theirs=" + neighbourValue + ", now=" + updatedValue);
        } catch (Exception e) {
            logger.warning(() -> "Error synchronizing with " + neighbour + ": " + e);
        }
    }

}

// waits for other peers: registers new neighbours and answers their synchronizations
class Listener implements Runnable {
	static final int PEER_PORT = 20000;
    static final int CONNECT_TIMEOUT_MS = 2000;
    @SuppressWarnings("NonConstantLogger")
	Logger logger;
	ServerSocket server;
	ConcurrentHashMap<String,String> map;
    PeerValue v;
    
	
    public Listener(Logger logger, String ipAddress, ConcurrentHashMap<String,String> map, PeerValue v) throws IOException {
		this.logger = logger;
		this.map = map;
		this.server = new ServerSocket(PEER_PORT, 50, InetAddress.getByName(ipAddress));
        this.v = v;
		
    }

    @Override
	public void run() { // the thread's body
		while(true){
			try (
				Socket s = server.accept();
				BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
                PrintWriter out = new PrintWriter(s.getOutputStream(), true);
			) {
				s.setSoTimeout(1000); // read timeout
                String input = in.readLine(); // "register:p1" or "sync:0.25"
                if(input != null){
                    String[] separate_input = input.split(":");
                    if(separate_input.length == 2 && "register".equals(separate_input[0])){
                        String newPeer = separate_input[1];
                        map.put(newPeer, newPeer);
                        logger.info(() -> "Current map:" + map);
                        out.println("ok");
                        logger.info(() -> "Peer registered: " + newPeer);
                    } else if (separate_input.length == 2 && "sync".equals(separate_input[0])) {
                        double newValue = Double.parseDouble(separate_input[1]);
                        double oldValue = v.updateValue(newValue);
                        out.println(oldValue);
                        logger.info(() -> "Old value " + oldValue + " now averaged with " + newValue);
                    }
                    else {
                        logger.warning("Message not accepted.");
                    }
                } else {
                    logger.warning("Message not accepted.");
                }
				
			} catch (Exception e) {
				logger.warning(() -> "Error handling a connection: " + e);
			}
		}
	}


}
// at random moments (Poisson, 2 per minute), starts a synchronization with a random neighbour
class Synchronizer implements Runnable {
    Peer peer;
    PeerValue v;
    ConcurrentHashMap<String,String> map;
    PoissonProcess pp;
    Random random;
    Logger logger;

    public Synchronizer(Peer peer, PeerValue v, ConcurrentHashMap<String,String> map, Logger logger){
        this.peer = peer;
        this.v = v;
        this.map = map;
        this.random = new Random();
        String lambdaText = System.getenv("LAMBDA");
        double lambda = (lambdaText == null) ? 2.0 : Double.parseDouble(lambdaText);
        this.pp = new PoissonProcess(lambda, random);
        this.logger = logger;
    }
    public void run(){
        while(true){
			try {
				double time = pp.timeForNextEvent() * 60 * 1000;
				Thread.sleep((long) (time));
				peer.sync(v, map);
			} catch (Exception e) {
				logger.severe(() -> "synchronization interrupted: " + e.getMessage());
			}

		}
    }
}
