package assignment.mutextokenring;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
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
			System.out.println("usage: peer <next-IP> <server-IP> [start]");
            return;
		}
		String nextIP = args[0];
		String serverIP = args[1];
		boolean starter = args.length > 2 && args[2].equals("start");
		ConcurrentLinkedQueue<String> q = new ConcurrentLinkedQueue<>();

		String myHost = InetAddress.getLocalHost().getHostName();
        Peer peer = new Peer(myHost);
        peer.logger.info(() -> "new peer @ host=" + myHost + ", next=" + nextIP + ", server=" + serverIP);
		TokenListener listener = new TokenListener(nextIP, peer.logger, TOKEN_PORT, LISTEN_ALL, q, serverIP);
		RequestGenerator rg = new RequestGenerator(q, peer.logger);
		new Thread(listener).start();
		new Thread(rg).start();
		if (starter) {
            peer.logger.info("I am the starter: injecting the first token");
            listener.handleToken();
        }
    }
}

class TokenListener implements Runnable {
	static final int SERVER_PORT = 20000;
	static final String TOKEN = "fcup";
	String nextIP;
	String serverIP;
    @SuppressWarnings("NonConstantLogger")
	Logger logger;
	int tokenPort;
	ServerSocket server;
	ConcurrentLinkedQueue<String> q;

    public TokenListener(String nextIP, Logger logger, int tokenPort, String ipAddress, ConcurrentLinkedQueue<String> q, String serverIP) throws IOException {
		this.nextIP = nextIP;
		this.logger = logger;
		this.tokenPort = tokenPort;
		this.serverIP = serverIP;
		this.q = q;
		this.server = new ServerSocket(tokenPort, 1, InetAddress.getByName(ipAddress));
		
    }

    @Override
	public void run() { // the thread's body
		while(true){
			try (
				Socket s = server.accept();
				BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
			) {
				String token = in.readLine();
				if(TOKEN.equals(token)){
					logger.info("got token from previous peer");
					handleToken();
					
				} else {
					logger.warning(() -> "expected token, got: " + token);
				}
			} catch (Exception e) {
				logger.severe(() -> "error while receiving the token: " + e.getMessage());
			}
		}
	}

	public void passToken() throws InterruptedException {
		Thread.sleep(1000);
		boolean sent = false;
		while(!sent){
			try (
			Socket s = new Socket(nextIP, tokenPort);
			PrintWriter out = new PrintWriter(s.getOutputStream(), true);) {
				out.println(TOKEN);
				sent = true;
				logger.info(() -> "token was passed to " + nextIP + " successfully.");
			} catch (Exception e) {
				logger.severe(() -> "could not pass token to " + nextIP + ": " + e.getMessage());
				Thread.sleep(1000);
		}
		}
	}

	public void handleToken() throws InterruptedException {
		int size = q.size();
		if (size==0){
			passToken();
		} else {
			try (Socket s = new Socket(serverIP, SERVER_PORT);
				PrintWriter out = new PrintWriter(s.getOutputStream(), true);
				BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()))) {
				while(size>0){
					String request = q.poll();
					out.println(request);
					String answer = in.readLine();
					if(answer == null || answer.startsWith("error:")){
						logger.warning(answer);
					} else {
						logger.info(() -> request + " = " + answer);
					}
					size--;
				}
			} catch (Exception e) {
				logger.severe(() -> "token could not be handled: " + e.getMessage());
			}
			passToken();
		}
	}
}

class RequestGenerator implements Runnable {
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