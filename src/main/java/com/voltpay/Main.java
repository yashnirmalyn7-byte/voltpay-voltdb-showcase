package com.voltpay;

import com.sun.net.httpserver.HttpServer;
import com.voltpay.api.ApiHandler;
import com.voltpay.config.AppConfig;
import com.voltpay.service.HybridPaymentEngine;

import java.net.InetSocketAddress;
import java.util.concurrent.Executors;

public class Main {

    public static void main(String[] args) throws Exception {
        AppConfig config = AppConfig.fromEnv();
        HybridPaymentEngine engine = new HybridPaymentEngine(config);

        HttpServer server = HttpServer.create(new InetSocketAddress(config.httpPort()), 0);
        server.createContext("/", new ApiHandler(engine));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutting down VoltPay...");
            server.stop(1);
            engine.close();
        }));

        server.start();
        System.out.println("===============================================================");
        System.out.println("  VoltPay — VoltDB Real-Time Payments & Fraud Showcase");
        System.out.println("  Dashboard:  http://localhost:" + config.httpPort());
        System.out.println("  Mode:       " + engine.getStatus().mode());
        System.out.println("  VoltDB:     " + config.voltHost() + ":" + config.voltPort());
        System.out.println("===============================================================");
    }
}
