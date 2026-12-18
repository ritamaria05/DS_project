package assignment.mutextokenring;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.NoSuchElementException;
import java.util.Scanner;

public class Server {
    final private ServerSocket server;

    public Server(String ipAddress) throws Exception {
        this.server = new ServerSocket(20000, 1, InetAddress.getByName(ipAddress));
    }

    private void listen() throws Exception {
	while(true) {
	    Socket client = this.server.accept();
	    String clientAddress = client.getInetAddress().getHostAddress();
	    System.out.printf("\r\nnew connection from %s\n", clientAddress);
	    new Thread(new ConnectionHandler(clientAddress, client)).start();
	}
    }
    
    public InetAddress getSocketAddress() {
	return this.server.getInetAddress();
    }
        
    public int getPort() {
	return this.server.getLocalPort();
    }
    
    public static void main(String[] args) throws Exception {
	Server app = new Server(args[0]);
	System.out.printf("\r\nrunning server: host=%s @ port=%d\n",
	    app.getSocketAddress().getHostAddress(), app.getPort());
	app.listen();
    }
}

class ConnectionHandler implements Runnable {
    String clientAddress;
    Socket clientSocket;

    public ConnectionHandler(String clientAddress, Socket clientSocket) {
        this.clientAddress = clientAddress;
        this.clientSocket  = clientSocket;
    }

    @Override
    public void run() {
        // (1) try-with-resources: socket, reader and writer are closed automatically,
        //     whether the loop ends normally or an exception escapes
        try (Socket socket = clientSocket;
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            String command;
            // (2) same loop as before, written more compactly
            while ((command = in.readLine()) != null) {
                System.out.printf("message from %s : %s\n", clientAddress, command);
                out.println(process(command));   // (3) ALWAYS reply, success or error
            }
            System.out.printf("connection from %s closed\n", clientAddress);

        } catch (IOException e) {
            // (4) connection-level problem: log it, don't swallow it
            System.err.printf("connection error with %s: %s\n", clientAddress, e.getMessage());
        }
    }

    // (5) parsing + computing in its own method; never throws, always returns a reply
    private String process(String command) {
        try (Scanner sc = new Scanner(command).useDelimiter(":")) {
            String op = sc.next();
            double x  = Double.parseDouble(sc.next());
            double y  = Double.parseDouble(sc.next());
            return switch (op) {
                case "add" -> String.valueOf(x + y);
                case "sub" -> String.valueOf(x - y);
                case "mul" -> String.valueOf(x * y);
                case "div" -> String.valueOf(x / y);
                default    -> "error:unknown operation '" + op + "'";   // (6)
            };
        } catch (NoSuchElementException | NumberFormatException e) {   // (7)
            return "error:bad request '" + command + "' (expected op:x:y)";
        }
    }
}
