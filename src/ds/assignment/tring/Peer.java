package ds.assignment.tring;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.logging.FileHandler;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import poisson.PoissonProcess;

public class Peer {
	static final int TOKEN_PORT = 3000;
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
		if(args.length<2){
			System.out.println("usage: peer <server-IP> <ring> [start]");
            return;
		}
		String serverIP = args[0];
		String ring = args[1];
		boolean starter = args.length > 2 && args[2].equals("start");
		ConcurrentLinkedQueue<String> q = new ConcurrentLinkedQueue<>();

		String myHost = InetAddress.getLocalHost().getHostName();
        Peer peer = new Peer(myHost);
        peer.logger.info(() -> "new peer @ host=" + myHost + ", server=" + serverIP + ", ring=" + ring);
		TokenListener listener = new TokenListener(peer.logger, TOKEN_PORT, LISTEN_ALL, q, serverIP, myHost, ring);
		// to give JVM a thread to use when it shuts down this program: on shutdown (SIGTERM/Ctrl+C), hand the token over before the JVM exits
		// it calls leave
		Runtime.getRuntime().addShutdownHook(new Thread(listener::leave));
		RequestGenerator rg = new RequestGenerator(q, peer.logger);
		new Thread(listener).start();
		new Thread(rg).start();
		if (starter) {
            peer.logger.info("I am the starter: injecting the first token");
            listener.handleToken();
        }
    }
}

class TokenListener implements Runnable { // Handles the token: sends the requests to the server from the queue, prints the answers, passes the token, and handles failures
	static final int SERVER_PORT = 20000;
	static final String TOKEN = "fcup";
	static final int MAX_RETRIES = 5;
	static final int CONNECT_TIMEOUT_MS = 2000;
	static final long LEAVE_DEADLINE_MS = 8000;
	static final int READ_TIMEOUT_MS = 2000;
	static final int HOLD_MS = 1000;
	String nextIP;
	String serverIP;
    @SuppressWarnings("NonConstantLogger")
	Logger logger;
	int tokenPort;
	ServerSocket server;
	ConcurrentLinkedQueue<String> q;
	ArrayList<String> ring;
	String peername;
	volatile boolean holding; // guarantees that a change made by one thread is always seen by the other: holding the token
	volatile boolean leaving; // guarantees that a change made by one thread is always seen by the other: leaving the ring
	
    public TokenListener(Logger logger, int tokenPort, String ipAddress, ConcurrentLinkedQueue<String> q, String serverIP, String peername, String ring) throws IOException {
		this.logger = logger;
		this.tokenPort = tokenPort;
		this.serverIP = serverIP;
		this.q = q;
		this.server = new ServerSocket(tokenPort, 1, InetAddress.getByName(ipAddress));
		this.peername = peername;
		this.ring = new ArrayList<>(Arrays.asList(ring.split(",")));
		findPeer();
		
    }

    @Override
	public void run() { // the thread's body
		while(true){
			try (
				Socket s = server.accept();
				BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
			) {
				String token = in.readLine();
				if(token == null) {
					logger.warning("token is null.");
					continue;
				}
				// split between ring and token (token:ring)
				String[] t = token.split(":");
				if(t.length == 2){
					String token_word = t[0]; 
					if(TOKEN.equals(token_word)){
						holding = true;
						logger.info("got token from previous peer");
						this.ring = new ArrayList<>(Arrays.asList(t[1].split(",")));
						findPeer(); // in case the next peer left, finds the next one to send the token
						handleToken();
					} else {
						logger.warning(() -> "expected token, got: " + token);
					}
				} else {
					logger.severe("Token is missing information.");
				}
			} catch (Exception e) {
				logger.severe(() -> "error while receiving the token: " + e.getMessage());
			}
		}
	}

	public void passToken() throws InterruptedException {
		Thread.sleep(HOLD_MS);
		boolean sent = false;
		int retries = 0;
		while(!sent){
			if(ring.size()==1 && leaving){
				// one peer left
				logger.info("last peer leaving, the token ends here");
				return;
			}
			try (Socket s = new Socket()) {
				s.connect(new InetSocketAddress(nextIP, tokenPort), CONNECT_TIMEOUT_MS);
				PrintWriter out = new PrintWriter(s.getOutputStream(), true);
				if(leaving){
					ArrayList<String> ring_clone = new ArrayList<>(ring); // if the pass fails, findPeer() still needs this peer in the ring
					ring_clone.remove(peername);
					out.println(TOKEN + ":" + String.join(",", ring_clone));
				} else {
					out.println(TOKEN + ":" + String.join(",", ring));
				}
				sent = true;
				logger.info(() -> "token was passed to " + nextIP + " successfully.");
			} catch (Exception e) {
				logger.severe(() -> "could not pass token to " + nextIP + ": " + e.toString());
				retries++;
				Thread.sleep(1000);
				// extra: handleFailure if we couldn't pass the token after MAX_RETRIES failed, we treat the peer as dead
				if(retries>=MAX_RETRIES){
					handleFailure();
					retries = 0;
				}
			}
		}
	}

	public void handleFailure(){
		logger.warning(() -> nextIP + " is unreachable after " + MAX_RETRIES + " tries");
		// remove nextIP if the peer is unreachable (left)
		ring.remove(nextIP);
		int size = ring.size();
		if(size==1){
			logger.warning(() -> "The ring has only one element, " + peername); // stops being a ring, the peer is isolated and doesn't pass the token to anyone except itself
		}
		findPeer();
	}

	public void leave(){
		leaving = true;
		System.out.println("stop requested (holding = " + holding + ")");
		logger.info(() -> "stop requested (holding = " + holding + ")");
		if(!holding) return;
		// if the peer that is leaving is holding, wait till it's not
		long start_time = System.currentTimeMillis();
		while(holding && System.currentTimeMillis() - start_time <LEAVE_DEADLINE_MS){
			try {
				Thread.sleep(100);
			} catch (Exception e) {
				logger.warning("interrupted while waiting");
				break;
			}
		}
		if(holding){
			System.out.println("deadline reached, token may be lost");
			logger.info("deadline reached, token may be lost");
		} else {
			System.out.println("token handed over, leaving");
			logger.info("token handed over, leaving");
		}
		
	}

	public void handleToken() throws InterruptedException {
		holding = true;
		int size = q.size();
		if (size==0 || leaving){ // if size==0, no requests to be sent or this peer is stopping - pass
			passToken();
			holding = false;
		} else {
			try (Socket s = new Socket()){
				s.connect(new InetSocketAddress(serverIP, SERVER_PORT), CONNECT_TIMEOUT_MS);
				PrintWriter out = new PrintWriter(s.getOutputStream(), true);
				BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
					s.setSoTimeout(READ_TIMEOUT_MS); // to not wait more than the established timeout for a read
				while(size>0){
					String request = q.poll();
					out.println(request);
					String answer = in.readLine();
					if(answer == null){
						logger.warning(() -> "no answer from server for " + request);
						break;
					}  else if (answer.startsWith("error:")) {
						logger.warning(() -> request + " rejected: " + answer);
					} else {
						logger.info(() -> request + " = " + answer);
					}
					size--;
				}
			} catch (Exception e) {
				logger.severe(() -> "token could not be handled: " + e.getMessage());
			}
			passToken();
			holding = false;
		}
	}

	public final void findPeer(){ // finds the next peer to send the token, since a peer can be unreachable or can leave the ring
		int i = ring.indexOf(peername);
		String previous = nextIP;
		if(i==-1){
			logger.severe("my name is not in the ring.");
			nextIP = ring.get(0);
			return;
		}
		nextIP = ring.get((i + 1) % ring.size());
		if(!nextIP.equals(previous)){
			logger.info(() -> "the next peer is: " + nextIP);
		}
	}
}

class RequestGenerator implements Runnable { // at random moments, creates a random operation and puts it in the peer's queue
	static final String[] OPS = {"add", "sub", "mul", "div"};
	ConcurrentLinkedQueue<String> q;
	Logger logger;
	PoissonProcess pp;
	Random random;

    public RequestGenerator(ConcurrentLinkedQueue<String> q, Logger logger) {
		this.q = q;
		this.logger = logger;
		this.random = new Random();
		this.pp = new PoissonProcess(4.0, random);
    }
	
    @SuppressWarnings("UseSpecificCatch")
    @Override
	public void run(){
		while(true){
			try {
				double time = pp.timeForNextEvent() * 60 * 1000;
				Thread.sleep((long) (time));
				String op = OPS[random.nextInt(OPS.length)];
				double a = random.nextDouble(100);
				double b = random.nextDouble(100);
				String command  = op + ":" + a + ":" + b;
				q.add(command);
				logger.info(() -> "new request added to the queue: " + command);
			} catch (Exception e) {
				logger.severe(() -> "request generator interrupted: " + e.getMessage());
			}

		}
	}
	
	

}