package com.castle;

import com.castle.broker.BrokerState;
import com.castle.network.Server;

import java.io.IOException;

/**
 * Entry point. Deliberately dumb: parse two settings, start the server, get out of the way.
 */
public final class Broker {

    private static final String VERSION = "0.1.0";

    private Broker() {
    }

    public static void main(String[] args) throws IOException {
        String host = System.getProperty("castle.host", "127.0.0.1");
        int port = Integer.getInteger("castle.port", 9092);

        System.out.printf("castle %s — listening on %s:%d%n", VERSION, host, port);
        System.out.println("waiting for connections (ctrl-c to stop)");

        new Server(BrokerState.singleBroker(host, port)).run();
    }
}
